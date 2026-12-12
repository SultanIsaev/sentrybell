package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sentrybell/internal/indicator"
	"sentrybell/internal/latency"
	"sentrybell/internal/price"
	"sentrybell/internal/rules"
)

const (
	MaxBatch       = 1024
	maxBatchAlerts = 8192
	maxRules       = 16000
	maxUserRules   = 1000
	maxEvalSymbols = 20000
	maxFeedSymbols = 4096
)

var (
	ErrBusy          = errors.New("engine queue is full; retry later")
	ErrUnavailable   = errors.New("engine is temporarily unavailable")
	ErrCommitUnknown = errors.New("database commit outcome is unknown")
	ErrNotFound      = errors.New("rule was not found")
	ErrCapacity      = errors.New("engine capacity reached")
	ErrHistoryWindow = errors.New("more than 10000 alerts match; use a more recent since timestamp")
	ErrStaleMarket   = errors.New("market tick precedes the last committed tick")
)

type InputError string

func (e InputError) Error() string { return string(e) }

type Tick struct {
	Symbol     string
	Price      float64
	Time       time.Time
	ReceivedAt time.Time
}

type SymbolState struct {
	LastPrice     float64                     `json:"last_price"`
	LastTick      time.Time                   `json:"last_tick"`
	Sequence      int64                       `json:"sequence"`
	Matches       map[string]bool             `json:"matches"`
	Indicators    map[string]*indicator.Track `json:"indicators,omitempty"`
	previous      price.Value
	matchesShared bool
}

type Alert struct {
	ID          string          `json:"alert_id"`
	RuleID      string          `json:"rule_id"`
	User        string          `json:"-"`
	Symbol      string          `json:"symbol"`
	Sequence    int64           `json:"-"`
	TriggeredAt time.Time       `json:"triggered_at"`
	DetectedAt  time.Time       `json:"detected_at"`
	Values      json.RawMessage `json:"values"`
	ReceivedAt  time.Time       `json:"-"`
}

type Change struct {
	Create *rules.Rule
	Delete *rules.Rule
	States map[string]*SymbolState // nil removes a symbol's checkpoint.
	Alerts []Alert
	News   *NewsWrite
	market bool
}

type Store interface {
	Load(context.Context) ([]rules.Rule, map[string]*SymbolState, error)
	Apply(context.Context, Change) ([]Alert, error)
}

type AlertPublisher interface {
	Publish([]Alert)
}

type Stats struct {
	Accepted         uint64           `json:"accepted_ticks"`
	Stale            uint64           `json:"stale_market_ticks"`
	Busy             uint64           `json:"queue_rejections"`
	Failures         uint64           `json:"persistence_failures"`
	QueueNS          uint64           `json:"queue_wait_ns_total"`
	EvalNS           uint64           `json:"evaluation_ns_total"`
	CommitNS         uint64           `json:"persistence_ns_total"`
	Commits          uint64           `json:"persistence_operations"`
	MarketFailed     uint64           `json:"market_ticks_failed"`
	MarketQueue      latency.Snapshot `json:"market_queue"`
	MarketEvaluation latency.Snapshot `json:"market_evaluation_per_batch"`
	WriterQueue      latency.Snapshot `json:"writer_queue"`
	Transaction      latency.Snapshot `json:"transaction"`
	MarketDurable    latency.Snapshot `json:"market_receive_to_durable"`
}

type Engine struct {
	store            Store
	publisher        AlertPublisher
	warmup           Warmup
	now              func() time.Time
	waiters          chan struct{}
	gate             chan struct{}
	failed           chan struct{}
	failOnce         sync.Once
	failure          error
	stopping         chan struct{}
	closeOnce        sync.Once
	admission        sync.RWMutex
	marketShards     [marketShardCount]marketShard
	marketWorkers    sync.WaitGroup
	writes           chan writeRequest
	writerDone       chan struct{}
	writerCtx        context.Context
	stopWriter       context.CancelFunc
	byUser           map[string]map[string]*rules.Rule
	bySymbol         map[string][]*rules.Rule
	byNewsSymbol     map[string][]*rules.Rule
	matchers         map[string]*symbolMatcher
	states           map[string]*SymbolState
	ruleCount        int
	evalSymbols      int
	marketSymbols    int
	indicatorSymbols int
	subscriptions    atomic.Pointer[[]string]
	accepted         atomic.Uint64
	stale            atomic.Uint64
	busy             atomic.Uint64
	failures         atomic.Uint64
	queueNS          atomic.Uint64
	evalNS           atomic.Uint64
	commitNS         atomic.Uint64
	commits          atomic.Uint64
	marketFailed     atomic.Uint64
	marketQueue      latency.Histogram
	marketEvaluation latency.Histogram
	writerQueue      latency.Histogram
	transaction      latency.Histogram
	marketDurable    latency.Histogram
}

func New(ctx context.Context, store Store, publisher AlertPublisher, warmup Warmup) (*Engine, error) {
	definitions, states, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	writerCtx, stopWriter := context.WithCancel(context.Background())
	e := &Engine{
		store: store, publisher: publisher, warmup: warmup, now: time.Now, waiters: make(chan struct{}, 64),
		gate: make(chan struct{}, 1), failed: make(chan struct{}), stopping: make(chan struct{}),
		byUser: make(map[string]map[string]*rules.Rule), bySymbol: make(map[string][]*rules.Rule),
		states: make(map[string]*SymbolState), byNewsSymbol: make(map[string][]*rules.Rule), matchers: make(map[string]*symbolMatcher),
		writes: make(chan writeRequest, marketShardCount+1), writerDone: make(chan struct{}),
		writerCtx: writerCtx, stopWriter: stopWriter,
	}
	for i := range e.marketShards {
		e.marketShards[i] = marketShard{
			inbox: make(chan marketWork, marketQueueSize), states: make(map[string]*SymbolState), matchers: make(map[string]*symbolMatcher),
		}
	}
	for symbol, state := range states {
		restored := *state
		restored.previous = price.FromFloat(state.LastPrice)
		if strings.HasPrefix(symbol, rules.EvalPrefix) {
			e.states[symbol] = &restored
			e.evalSymbols++
		} else {
			e.marketShards[marketShardIndex(symbol)].states[symbol] = &restored
		}
	}
	for i := range definitions {
		e.add(&definitions[i])
	}
	go e.runWriter()
	for i := range e.marketShards {
		shard := &e.marketShards[i]
		e.marketWorkers.Go(func() { e.runMarket(shard) })
	}
	e.publishSubscriptions()
	return e, nil
}

func (e *Engine) Failed() <-chan struct{} { return e.failed }

func (e *Engine) Failure() error {
	<-e.failed
	return e.failure
}

// Close stops admission and drains market shards before shutting down
// persistence. Callers stop transport producers before closing the engine.
func (e *Engine) Close() {
	e.closeOnce.Do(func() {
		deadline := time.AfterFunc(10*time.Second, e.stopWriter)
		defer deadline.Stop()
		defer e.stopWriter()
		e.admission.Lock()
		close(e.stopping)
		e.admission.Unlock()
		e.gate <- struct{}{}
		for i := range e.marketShards {
			close(e.marketShards[i].inbox)
		}
		e.marketWorkers.Wait()
		close(e.writes)
		<-e.writerDone
		<-e.gate
	})
}

func (e *Engine) Stats() Stats {
	return Stats{
		Accepted: e.accepted.Load(), Stale: e.stale.Load(), Busy: e.busy.Load(), Failures: e.failures.Load(),
		QueueNS: e.queueNS.Load(), EvalNS: e.evalNS.Load(), CommitNS: e.commitNS.Load(),
		Commits: e.commits.Load(), MarketFailed: e.marketFailed.Load(),
		MarketQueue: e.marketQueue.Snapshot(), MarketEvaluation: e.marketEvaluation.Snapshot(),
		WriterQueue: e.writerQueue.Snapshot(), Transaction: e.transaction.Snapshot(), MarketDurable: e.marketDurable.Snapshot(),
	}
}

func (e *Engine) Subscriptions() []string {
	return *e.subscriptions.Load()
}

func (e *Engine) publishSubscriptions() {
	symbols := make([]string, 0, e.marketSymbols)
	for symbol := range e.bySymbol {
		if !strings.HasPrefix(symbol, rules.EvalPrefix) {
			symbols = append(symbols, symbol)
		}
	}
	slices.Sort(symbols)
	if current := e.subscriptions.Load(); current != nil && slices.Equal(*current, symbols) {
		return
	}
	e.subscriptions.Store(&symbols)
}

// A single gate owns the index and committed observations. The waiting room
// bounds concurrent work. No request from either source can interleave with a
// batch between checking its timestamps and committing its results.
func (e *Engine) acquire(ctx context.Context) (func(), error) {
	start := time.Now()
	select {
	case e.waiters <- struct{}{}:
	default:
		e.busy.Add(1)
		return nil, ErrBusy
	}
	select {
	case e.gate <- struct{}{}:
		<-e.waiters
	case <-ctx.Done():
		<-e.waiters
		return nil, ctx.Err()
	case <-e.stopping:
		<-e.waiters
		return nil, ErrUnavailable
	}
	unlock := func() { <-e.gate }
	select {
	case <-e.failed:
		unlock()
		return nil, ErrUnavailable
	case <-e.stopping:
		unlock()
		return nil, ErrUnavailable
	default:
	}
	if err := ctx.Err(); err != nil {
		unlock()
		return nil, err
	}
	e.queueNS.Add(uint64(time.Since(start)))
	return unlock, nil
}

func (e *Engine) commit(change Change) error {
	// Active commands retain ownership until persistence has a definite
	// result, even if an HTTP client disconnects after admission.
	req := writeRequest{change: change, reply: make(chan error, 1), queuedAt: time.Now()}
	e.writes <- req
	return <-req.reply
}

func (e *Engine) add(rule *rules.Rule) {
	if e.byUser[rule.User] == nil {
		e.byUser[rule.User] = make(map[string]*rules.Rule)
	}
	e.byUser[rule.User][rule.ID] = rule
	e.ruleCount++
	if rule.News != nil {
		for _, symbol := range rule.Symbols {
			e.byNewsSymbol[symbol] = append(e.byNewsSymbol[symbol], rule)
		}
	}
	if !rule.IsStream() {
		return
	}
	for _, symbol := range rule.Symbols {
		if len(e.bySymbol[symbol]) == 0 && !strings.HasPrefix(symbol, rules.EvalPrefix) {
			e.marketSymbols++
		}
		e.bySymbol[symbol] = append(e.bySymbol[symbol], rule)
		matchers := e.matchersForSymbol(symbol)
		matcher := matchers[symbol]
		if matcher == nil {
			matcher = &symbolMatcher{}
			matchers[symbol] = matcher
		}
		hadIndicators := len(matcher.indicators) > 0
		matcher.add(symbol, rule, e.stateForSymbol(symbol))
		if !hadIndicators && len(matcher.indicators) > 0 {
			e.indicatorSymbols++
		}
	}
}

func (e *Engine) Create(ctx context.Context, user string, rule rules.Rule) (string, error) {
	warm, err := e.warmRule(ctx, rule)
	if err != nil {
		return "", err
	}
	unlock, err := e.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer unlock()
	if e.ruleCount >= maxRules || len(e.byUser[user]) >= maxUserRules {
		return "", ErrCapacity
	}
	marketSymbols, newsSymbols := e.marketSymbols, len(e.byNewsSymbol)
	for _, symbol := range rule.Symbols {
		if rule.IsStream() && !strings.HasPrefix(symbol, rules.EvalPrefix) && len(e.bySymbol[symbol]) == 0 {
			marketSymbols++
		}
		if rule.News != nil && len(e.byNewsSymbol[symbol]) == 0 {
			newsSymbols++
		}
	}
	if marketSymbols > maxFeedSymbols || newsSymbols > maxNewsSymbols {
		return "", ErrCapacity
	}
	if rule.IsStream() {
		resume, err := e.pauseMarket(ctx, rule.Symbols)
		if err != nil {
			return "", err
		}
		defer resume()
	}
	rule.ID, rule.User = rand.Text(), user
	rule.CreatedAt = e.now().UTC().Truncate(time.Microsecond)
	if _, indexed := rule.Compiled.PriceThreshold(); indexed && rule.IsStream() {
		rule.CrossingStart = make(map[string]int64, len(rule.Symbols))
		for _, symbol := range rule.Symbols {
			var sequence int64
			if state := e.stateForSymbol(symbol); state != nil {
				sequence = state.Sequence
			}
			rule.CrossingStart[symbol] = sequence + 1
		}
	}
	indicatorChanges, err := e.prepareIndicatorRule(rule, warm)
	if err != nil {
		return "", err
	}
	if err := e.commit(Change{Create: &rule, States: indicatorChanges}); err != nil {
		return "", err
	}
	e.applyStates(indicatorChanges)
	changed := marketSymbols != e.marketSymbols
	e.add(&rule)
	if changed {
		e.publishSubscriptions()
	}
	return rule.ID, nil
}

func (e *Engine) List(ctx context.Context, user string) ([]rules.Rule, error) {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	list := make([]rules.Rule, 0, len(e.byUser[user]))
	for _, rule := range e.byUser[user] {
		list = append(list, *rule)
	}
	slices.SortFunc(list, func(a, b rules.Rule) int { return strings.Compare(a.ID, b.ID) })
	return list, nil
}

// BacktestRules copies immutable definitions under the catalog owner.
// Grouping and provider reads take place after releasing the gate.
func (e *Engine) BacktestRules(ctx context.Context) ([]rules.Rule, error) {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	definitions := make([]rules.Rule, 0, e.ruleCount)
	for _, owned := range e.byUser {
		for _, rule := range owned {
			if rule.News == nil && len(rule.StreamIndicators) == 0 {
				definitions = append(definitions, *rule)
			}
		}
	}
	return definitions, nil
}

// Get returns an immutable rule snapshot without retaining ownership during
// historical data retrieval and evaluation.
func (e *Engine) Get(ctx context.Context, user, id string) (rules.Rule, error) {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return rules.Rule{}, err
	}
	defer unlock()
	rule := e.byUser[user][id]
	if rule == nil {
		return rules.Rule{}, ErrNotFound
	}
	return *rule, nil
}

func (e *Engine) Delete(ctx context.Context, user, id string) error {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	rule := e.byUser[user][id]
	if rule == nil {
		return ErrNotFound
	}
	changed := make(map[string]*SymbolState)
	if rule.IsStream() {
		resume, err := e.pauseMarket(ctx, rule.Symbols)
		if err != nil {
			return err
		}
		defer resume()
		for _, symbol := range rule.Symbols {
			state := e.stateForSymbol(symbol)
			if state == nil {
				continue
			}
			if len(e.bySymbol[symbol]) == 1 && !strings.HasPrefix(symbol, rules.EvalPrefix) {
				changed[symbol] = nil
				continue
			}
			_, seen := state.Matches[id]
			if seen || len(rule.StreamIndicators) > 0 {
				next := beginState(state)
				next.removeMatch(id)
				if len(rule.StreamIndicators) > 0 {
					configs := make(seriesConfigs)
					for _, remaining := range e.bySymbol[symbol] {
						if remaining.ID != id {
							configs.include(remaining.StreamIndicators)
						}
					}
					next.configureIndicators(configs, nil)
				}
				changed[symbol] = next
			}
		}
	}
	if err := e.commit(Change{Delete: rule, States: changed}); err != nil {
		return err
	}
	delete(e.byUser[user], id)
	if len(e.byUser[user]) == 0 {
		delete(e.byUser, user)
	}
	e.ruleCount--
	if rule.News != nil {
		for _, symbol := range rule.Symbols {
			remaining := slices.DeleteFunc(e.byNewsSymbol[symbol], func(candidate *rules.Rule) bool { return candidate.ID == id })
			if len(remaining) == 0 {
				delete(e.byNewsSymbol, symbol)
			} else {
				e.byNewsSymbol[symbol] = remaining
			}
		}
	}
	previousMarketSymbols := e.marketSymbols
	if rule.IsStream() {
		for _, symbol := range rule.Symbols {
			matchers := e.matchersForSymbol(symbol)
			matcher := matchers[symbol]
			hadIndicators := len(matcher.indicators) > 0
			matcher.remove(symbol, rule)
			if hadIndicators && len(matcher.indicators) == 0 {
				e.indicatorSymbols--
			}
			if matcher.empty() {
				delete(matchers, symbol)
			}
			remaining := slices.DeleteFunc(e.bySymbol[symbol], func(candidate *rules.Rule) bool { return candidate.ID == id })
			if len(remaining) > 0 {
				e.bySymbol[symbol] = remaining
				continue
			}
			delete(e.bySymbol, symbol)
			if !strings.HasPrefix(symbol, rules.EvalPrefix) {
				e.marketSymbols--
			}
		}
	}
	if previousMarketSymbols != e.marketSymbols {
		e.publishSubscriptions()
	}
	e.applyStates(changed)
	return nil
}

func (e *Engine) ApplyEval(ctx context.Context, ticks []Tick) error {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	start := time.Now()
	if err := e.validateOrder(ticks); err != nil {
		return err
	}
	change := Change{States: make(map[string]*SymbolState)}
	for _, tick := range ticks {
		state := change.States[tick.Symbol]
		if state == nil {
			state = beginState(e.states[tick.Symbol])
			change.States[tick.Symbol] = state
		}
		change.Alerts, err = matchTick(state, e.matchers[tick.Symbol], tick, change.Alerts, e.now)
		if err != nil {
			return err
		}
	}
	e.evalNS.Add(uint64(time.Since(start)))
	if err := e.commit(change); err != nil {
		return err
	}
	e.applyStates(change.States)
	e.accepted.Add(uint64(len(ticks)))
	return nil
}

func (e *Engine) validateOrder(ticks []Tick) error {
	lastTick := make(map[string]time.Time)
	newEvalSymbols := 0
	for i, tick := range ticks {
		if !strings.HasPrefix(tick.Symbol, rules.EvalPrefix) {
			return InputError("eval batches must use EVAL: symbols")
		}
		last, seen := lastTick[tick.Symbol]
		if !seen {
			if state := e.states[tick.Symbol]; state != nil {
				last = state.LastTick
			} else {
				newEvalSymbols++
			}
		}
		if !last.IsZero() && tick.Time.Before(last) {
			return InputError(fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick %s",
				i, tick.Symbol, tick.Time.Format(time.RFC3339Nano), last.Format(time.RFC3339Nano)))
		}
		lastTick[tick.Symbol] = tick.Time
	}
	if e.evalSymbols+newEvalSymbols > maxEvalSymbols {
		return ErrCapacity
	}
	return nil
}

func (e *Engine) applyStates(changed map[string]*SymbolState) {
	for symbol, state := range changed {
		if matcher := e.matchersForSymbol(symbol)[symbol]; matcher != nil && state != nil {
			matcher.commitInitialObservations(state.Sequence)
		}
		if !strings.HasPrefix(symbol, rules.EvalPrefix) {
			states := e.marketShards[marketShardIndex(symbol)].states
			if state == nil {
				delete(states, symbol)
			} else {
				states[symbol] = state
			}
			continue
		}
		if e.states[symbol] == nil {
			e.evalSymbols++
		}
		e.states[symbol] = state
	}
}
