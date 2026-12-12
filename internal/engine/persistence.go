package engine

import (
	"context"
	"errors"
	"maps"
	"time"
)

// MaxAlertsPerCommit bounds a coalesced market transaction and sizes the
// delivery buffer for one committed batch.
const MaxAlertsPerCommit = maxBatchAlerts * 2

type writeRequest struct {
	change   Change
	reply    chan error
	queuedAt time.Time
}

// All PostgreSQL writes use one bounded queue. Unrelated market shards can
// submit staged changes in parallel. Neighboring market requests share a
// transaction, while eval and catalog commands keep their own boundaries.
func (e *Engine) runWriter() {
	defer close(e.writerDone)
	var pending *writeRequest
	var closed bool
	for {
		var first writeRequest
		if pending != nil {
			first, pending = *pending, nil
		} else {
			if closed {
				return
			}
			var open bool
			first, open = <-e.writes
			if !open {
				return
			}
		}

		combined := first.change
		var coalesced []writeRequest
		if combined.market {
		poll:
			for len(coalesced) < marketShardCount-1 {
				select {
				case next, open := <-e.writes:
					if !open {
						closed = true
						break poll
					}
					if !next.change.market || len(combined.Alerts)+len(next.change.Alerts) > MaxAlertsPerCommit {
						pending = &next
						break poll
					}
					if len(coalesced) == 0 {
						combined.States = maps.Clone(combined.States)
						combined.Alerts = append([]Alert(nil), combined.Alerts...)
					}
					maps.Copy(combined.States, next.change.States)
					combined.Alerts = append(combined.Alerts, next.change.Alerts...)
					coalesced = append(coalesced, next)
				default:
					break poll
				}
			}
		}

		started := time.Now()
		e.writerQueue.Observe(started.Sub(first.queuedAt))
		for _, job := range coalesced {
			e.writerQueue.Observe(started.Sub(job.queuedAt))
		}
		err := e.persist(combined)
		first.reply <- err
		for _, job := range coalesced {
			job.reply <- err
		}
	}
}

func (e *Engine) persist(change Change) error {
	select {
	case <-e.failed:
		return ErrUnavailable
	default:
	}

	if e.writerCtx.Err() != nil {
		return ErrUnavailable
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(e.writerCtx, 5*time.Second)
	defer cancel()
	alerts, err := e.store.Apply(ctx, change)
	if err != nil && change.market && ctx.Err() == nil && !errors.Is(err, ErrCommitUnknown) {
		// Transactions with a known rollback can be retried with the same
		// checkpoints and firing IDs. An uncertain commit requires reload.
		alerts, err = e.store.Apply(ctx, change)
	}
	elapsed := time.Since(started)
	e.commitNS.Add(uint64(elapsed))
	e.transaction.Observe(elapsed)
	e.commits.Add(1)
	if err == nil && e.publisher != nil && len(alerts) > 0 {
		e.publisher.Publish(alerts)
	}
	if err != nil {
		e.failures.Add(1)
		if errors.Is(err, ErrCommitUnknown) {
			e.fail(err)
		}
	}
	return err
}

func (e *Engine) fail(err error) {
	e.failOnce.Do(func() {
		e.failure = err
		close(e.failed)
	})
}
