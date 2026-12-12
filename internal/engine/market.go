package engine

import (
	"context"
	"errors"
	"strings"
	"time"

	"sentrybell/internal/rules"
)

const (
	marketShardCount = 16
	marketQueueSize  = 256
	marketBatchSize  = 32
)

type marketShard struct {
	inbox    chan marketWork
	states   map[string]*SymbolState
	matchers map[string]*symbolMatcher
}

type marketWork struct {
	tick  Tick
	at    time.Time
	reply chan error
	pause *marketPause
}

type marketPause struct {
	ready  chan struct{}
	resume chan struct{}
}

func marketShardIndex(symbol string) int {
	var hash uint32 = 2166136261
	for i := 0; i < len(symbol); i++ {
		hash = (hash ^ uint32(symbol[i])) * 16777619
	}
	return int(hash % marketShardCount)
}

func (e *Engine) stateForSymbol(symbol string) *SymbolState {
	if strings.HasPrefix(symbol, rules.EvalPrefix) {
		return e.states[symbol]
	}
	return e.marketShards[marketShardIndex(symbol)].states[symbol]
}

func (e *Engine) matchersForSymbol(symbol string) map[string]*symbolMatcher {
	if strings.HasPrefix(symbol, rules.EvalPrefix) {
		return e.matchers
	}
	return e.marketShards[marketShardIndex(symbol)].matchers
}

// Pause markers travel in the same FIFO as ticks. While parked, a shard
// transfers ownership of its state to the rule mutation until resume closes.
// The catalog gate prevents competing mutations from acquiring shards.
func (e *Engine) pauseMarket(ctx context.Context, symbols []string) (func(), error) {
	var wanted [marketShardCount]bool
	for _, symbol := range symbols {
		if !strings.HasPrefix(symbol, rules.EvalPrefix) {
			wanted[marketShardIndex(symbol)] = true
		}
	}
	var paused []*marketPause
	resume := func() {
		for _, marker := range paused {
			close(marker.resume)
		}
	}
	for i, needed := range wanted {
		if !needed {
			continue
		}
		marker := &marketPause{ready: make(chan struct{}), resume: make(chan struct{})}
		select {
		case e.marketShards[i].inbox <- marketWork{pause: marker}:
			paused = append(paused, marker)
		case <-ctx.Done():
			resume()
			return nil, ctx.Err()
		}
		select {
		case <-marker.ready:
		case <-ctx.Done():
			resume()
			return nil, ctx.Err()
		}
	}
	return resume, nil
}

func (e *Engine) EnqueueMarket(ctx context.Context, tick Tick) error {
	return e.submitMarket(ctx, tick, nil)
}

func (e *Engine) ApplyMarket(ctx context.Context, tick Tick) error {
	reply := make(chan error, 1)
	if err := e.submitMarket(ctx, tick, reply); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) submitMarket(ctx context.Context, tick Tick, reply chan error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.HasPrefix(tick.Symbol, rules.EvalPrefix) {
		return InputError("EVAL: symbols must use the evaluator")
	}
	e.admission.RLock()
	defer e.admission.RUnlock()
	select {
	case <-e.stopping:
		return ErrUnavailable
	case <-e.failed:
		return ErrUnavailable
	default:
	}
	shard := &e.marketShards[marketShardIndex(tick.Symbol)]
	select {
	case shard.inbox <- marketWork{tick: tick, at: time.Now(), reply: reply}:
		return nil
	default:
		e.busy.Add(1)
		return ErrBusy
	}
}

func (e *Engine) runMarket(shard *marketShard) {
	var batch [marketBatchSize]marketWork
	for work := range shard.inbox {
		if work.pause != nil {
			waitForMutation(work.pause)
			continue
		}
		batch[0] = work
		count := 1
		var pause *marketPause
	collect:
		for count < len(batch) {
			select {
			case next, ok := <-shard.inbox:
				if !ok {
					break collect
				}
				if next.pause != nil {
					pause = next.pause
					break collect
				}
				batch[count] = next
				count++
			default:
				break collect
			}
		}
		e.applyMarketBatch(shard, batch[:count])
		clear(batch[:count])
		if pause != nil {
			waitForMutation(pause)
		}
	}
}

func waitForMutation(pause *marketPause) {
	close(pause.ready)
	<-pause.resume
}

func (e *Engine) applyMarketBatch(shard *marketShard, work []marketWork) {
	started := time.Now()
	change := Change{market: true, States: make(map[string]*SymbolState, len(work))}
	var accepted [marketBatchSize]marketWork
	count := 0
	var batchErr error
	for _, job := range work {
		wait := started.Sub(job.at)
		e.queueNS.Add(uint64(wait))
		e.marketQueue.Observe(wait)
		tick := job.tick
		matcher := shard.matchers[tick.Symbol]
		if matcher == nil {
			job.respond(nil)
			continue
		}
		state := change.States[tick.Symbol]
		if state == nil {
			state = shard.states[tick.Symbol]
		}
		if state != nil && tick.Time.Before(state.LastTick) {
			e.stale.Add(1)
			job.respond(ErrStaleMarket)
			continue
		}
		accepted[count] = job
		count++
		if batchErr != nil {
			continue
		}
		if change.States[tick.Symbol] == nil {
			state = beginState(state)
			change.States[tick.Symbol] = state
		}
		change.Alerts, batchErr = matchTick(state, matcher, tick, change.Alerts, e.now)
	}
	evaluated := time.Since(started)
	e.evalNS.Add(uint64(evaluated))
	e.marketEvaluation.Observe(evaluated)
	if count == 0 {
		return
	}
	if batchErr == nil {
		batchErr = e.commit(change)
		if batchErr == nil {
			committedAt := time.Now()
			for symbol, state := range change.States {
				shard.states[symbol] = state
				shard.matchers[symbol].commitInitialObservations(state.Sequence)
			}
			e.accepted.Add(uint64(count))
			for _, job := range accepted[:count] {
				if !job.tick.ReceivedAt.IsZero() {
					e.marketDurable.Observe(committedAt.Sub(job.tick.ReceivedAt))
				}
			}
		}
	}
	if batchErr != nil {
		e.marketFailed.Add(uint64(count))
		if !errors.Is(batchErr, ErrUnavailable) {
			// A market tick that was admitted must not disappear as an
			// unnoticed hole. Restart at the last confirmed checkpoints.
			e.fail(batchErr)
		}
	}
	for _, job := range accepted[:count] {
		job.respond(batchErr)
	}
}

func (w marketWork) respond(err error) {
	if w.reply != nil {
		w.reply <- err
	}
}
