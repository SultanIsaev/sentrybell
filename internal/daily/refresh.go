package daily

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

const (
	refreshWorkers  = 4
	refreshInterval = 5 * time.Minute
)

type RuleSource interface {
	BacktestRules(context.Context) ([]rules.Rule, error)
}

type Refresher struct {
	source RuleSource
	data   MarketData
	store  SnapshotStore
	logger *slog.Logger
	now    func() time.Time

	targets   atomic.Int64
	completed atomic.Uint64
	failed    atomic.Uint64
	deferred  atomic.Uint64
}

type RefreshStats struct {
	Targets   int64  `json:"targets"`
	Completed uint64 `json:"completed"`
	Failed    uint64 `json:"failed"`
	Deferred  uint64 `json:"deferred"`
}

func NewRefresher(source RuleSource, data MarketData, store SnapshotStore, logger *slog.Logger) *Refresher {
	return &Refresher{source: source, data: data, store: store, logger: logger, now: time.Now}
}

func (r *Refresher) Stats() RefreshStats {
	return RefreshStats{r.targets.Load(), r.completed.Load(), r.failed.Load(), r.deferred.Load()}
}

func (r *Refresher) Run(ctx context.Context) {
	ctx = twelvedata.Background(ctx)
	for ctx.Err() == nil {
		if err := r.store.PruneSnapshots(ctx, r.now()); err != nil && ctx.Err() == nil {
			r.logger.Warn("prune daily snapshots", "error", err)
		}
		definitions, err := r.source.BacktestRules(ctx)
		if err == nil {
			r.runRound(ctx, refreshTargets(definitions))
		} else if ctx.Err() == nil {
			r.logger.Warn("read daily rules", "error", err)
		}
		if !waitRefresh(ctx, refreshInterval) {
			return
		}
	}
}

type refreshTarget struct {
	symbol     string
	indicators []rules.Indicator
	fields     []rules.Field
}

func refreshTargets(definitions []rules.Rule) []refreshTarget {
	bySymbol := make(map[string]*refreshTarget)
	for _, rule := range definitions {
		if rule.News != nil || len(rule.StreamIndicators) != 0 {
			continue
		}
		indicators, fields := rule.Compiled.Indicators(), rule.Compiled.Fields()
		for _, symbol := range rule.Symbols {
			if strings.HasPrefix(symbol, rules.EvalPrefix) {
				continue
			}
			target := bySymbol[symbol]
			if target == nil {
				target = &refreshTarget{symbol: symbol}
				bySymbol[symbol] = target
			}
			for _, spec := range indicators {
				if !slices.Contains(target.indicators, spec) {
					target.indicators = append(target.indicators, spec)
				}
			}
			for _, field := range fields {
				endpoint, _ := field.Parts()
				if !slices.ContainsFunc(target.fields, func(existing rules.Field) bool {
					other, _ := existing.Parts()
					return endpoint == other
				}) {
					target.fields = append(target.fields, field)
				}
			}
		}
	}
	targets := make([]refreshTarget, 0, len(bySymbol))
	for _, target := range bySymbol {
		targets = append(targets, *target)
	}
	slices.SortFunc(targets, func(a, b refreshTarget) int { return strings.Compare(a.symbol, b.symbol) })
	return targets
}

func (r *Refresher) runRound(ctx context.Context, targets []refreshTarget) {
	r.targets.Store(int64(len(targets)))
	var next atomic.Int64
	var workers sync.WaitGroup
	var failures atomic.Int64
	var firstError sync.Once
	var example error
	for range min(refreshWorkers, len(targets)) {
		workers.Go(func() {
			for ctx.Err() == nil {
				index := next.Add(1) - 1
				if index >= int64(len(targets)) {
					return
				}
				if err := r.retry(ctx, targets[index]); err != nil {
					if ctx.Err() != nil {
						return
					}
					failures.Add(1)
					r.failed.Add(1)
					firstError.Do(func() { example = err })
					continue
				}
				r.completed.Add(1)
			}
		})
	}
	workers.Wait()
	if count := failures.Load(); count > 0 {
		r.logger.Warn("daily snapshot refresh failed", "symbols", count, "targets", len(targets), "example", example)
	}
}

func (r *Refresher) retry(ctx context.Context, target refreshTarget) error {
	for ctx.Err() == nil {
		err := r.refresh(ctx, target)
		var limited twelvedata.RateLimitError
		var delay time.Duration
		switch {
		case errors.As(err, &limited):
			delay = max(time.Millisecond, limited.RetryAt.Sub(r.now()))
		case errors.Is(err, twelvedata.ErrBusy):
			delay = 100 * time.Millisecond
		default:
			return err
		}
		r.deferred.Add(1)
		if !waitRefresh(ctx, delay) {
			break
		}
	}
	return ctx.Err()
}

func (r *Refresher) refresh(ctx context.Context, target refreshTarget) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	history, err := r.data.Candles(ctx, target.symbol, standardHistoryPoints, r.now())
	if err != nil {
		return err
	}
	// One unavailable dependency should not prevent other rules on the
	// same symbol from keeping their own inputs warm.
	var failures error
	for _, field := range target.fields {
		_, err := r.data.Fundamentals(ctx, target.symbol, history.InstrumentType, []rules.Field{field})
		if refreshDeferred(err) {
			return err
		}
		failures = errors.Join(failures, err)
	}
	if len(history.Candles) == 0 {
		return failures
	}
	last := history.Candles[len(history.Candles)-1].Date
	for _, spec := range target.indicators {
		_, err := r.data.Indicators(ctx, target.symbol, last, standardHistoryPoints, []rules.Indicator{spec})
		if refreshDeferred(err) {
			return err
		}
		var invalid engine.InputError
		if !errors.As(err, &invalid) {
			failures = errors.Join(failures, err)
		}
	}
	return failures
}

func refreshDeferred(err error) bool {
	var limited twelvedata.RateLimitError
	return errors.As(err, &limited) || errors.Is(err, twelvedata.ErrBusy) || errors.Is(err, context.DeadlineExceeded)
}

func waitRefresh(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
