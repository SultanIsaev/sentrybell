package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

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
	Symbol string
	Price  float64
	Time   time.Time
}

type SymbolState struct {
	LastPrice float64         `json:"last_price"`
	LastTick  time.Time       `json:"last_tick"`
	Sequence  int64           `json:"sequence"`
	Matches   map[string]bool `json:"matches"`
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
}

type Change struct {
	Create *rules.Rule
	Delete *rules.Rule
	States map[string]*SymbolState // nil removes a symbol's checkpoint.
	Alerts []Alert
	News   *NewsWrite
}

type Store interface {
	Load(context.Context) ([]rules.Rule, map[string]*SymbolState, error)
	Apply(context.Context, Change) error
}

type Stats struct {
	Accepted uint64 `json:"accepted_ticks"`
	Stale    uint64 `json:"stale_market_ticks"`
	Busy     uint64 `json:"queue_rejections"`
	Failures uint64 `json:"persistence_failures"`
	QueueNS  uint64 `json:"queue_wait_ns_total"`
	EvalNS   uint64 `json:"evaluation_ns_total"`
}

type Engine struct {
	store         Store
	now           func() time.Time
	waiters       chan struct{}
	gate          chan struct{}
	failed        chan struct{}
	byUser        map[string]map[string]*rules.Rule
	bySymbol      map[string][]*rules.Rule
	byNewsSymbol  map[string][]*rules.Rule
	states        map[string]*SymbolState
	ruleCount     int
	evalSymbols   int
	marketSymbols int
	subscriptions atomic.Pointer[[]string]
	accepted      atomic.Uint64
	stale         atomic.Uint64
	busy          atomic.Uint64
	failures      atomic.Uint64
	queueNS       atomic.Uint64
	evalNS        atomic.Uint64
}

func New(ctx context.Context, store Store) (*Engine, error) {
	definitions, states, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	e := &Engine{
		store: store, now: time.Now, waiters: make(chan struct{}, 64),
		gate: make(chan struct{}, 1), failed: make(chan struct{}),
		byUser: make(map[string]map[string]*rules.Rule), bySymbol: make(map[string][]*rules.Rule),
		states: states, byNewsSymbol: make(map[string][]*rules.Rule),
	}
	if e.states == nil {
		e.states = make(map[string]*SymbolState)
	}
	for i := range definitions {
		e.add(&definitions[i])
	}
	for symbol := range e.states {
		if strings.HasPrefix(symbol, rules.EvalPrefix) {
			e.evalSymbols++
		}
	}
	e.publishSubscriptions()
	return e, nil
}

func (e *Engine) Failed() <-chan struct{} { return e.failed }

func (e *Engine) Stats() Stats {
	return Stats{e.accepted.Load(), e.stale.Load(), e.busy.Load(), e.failures.Load(), e.queueNS.Load(), e.evalNS.Load()}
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
	}
	unlock := func() { <-e.gate }
	select {
	case <-e.failed:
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

func (e *Engine) commit(ctx context.Context, change Change) error {
	// Once work starts, a disconnected HTTP client cannot interrupt COMMIT.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := e.store.Apply(ctx, change)
	if err != nil {
		e.failures.Add(1)
	}
	if errors.Is(err, ErrCommitUnknown) {
		// In-memory state may now differ from PostgreSQL. Exit and restore
		// from storage before accepting another write.
		close(e.failed)
	}
	return err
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
	}
}

func (e *Engine) Create(ctx context.Context, user string, rule rules.Rule) (string, error) {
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
	rule.ID, rule.User = rand.Text(), user
	rule.CreatedAt = e.now().UTC().Truncate(time.Microsecond)
	if err := e.commit(ctx, Change{Create: &rule}); err != nil {
		return "", err
	}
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
		for _, symbol := range rule.Symbols {
			state := e.states[symbol]
			if state == nil {
				continue
			}
			if len(e.bySymbol[symbol]) == 1 && !strings.HasPrefix(symbol, rules.EvalPrefix) {
				changed[symbol] = nil
				continue
			}
			if _, seen := state.Matches[id]; seen {
				next := *state
				next.Matches = maps.Clone(state.Matches)
				delete(next.Matches, id)
				changed[symbol] = &next
			}
		}
	}
	if err := e.commit(ctx, Change{Delete: rule, States: changed}); err != nil {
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
	return e.apply(ctx, ticks, true)
}

func (e *Engine) ApplyMarket(ctx context.Context, tick Tick) error {
	return e.apply(ctx, []Tick{tick}, false)
}

func (e *Engine) apply(ctx context.Context, ticks []Tick, eval bool) error {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if !eval && len(e.bySymbol[ticks[0].Symbol]) == 0 {
		return nil
	}
	start := time.Now()
	if err := e.validateOrder(ticks, eval); err != nil {
		return err
	}
	change := Change{States: make(map[string]*SymbolState)}
	for _, tick := range ticks {
		state := change.States[tick.Symbol]
		if state == nil {
			state = &SymbolState{Matches: make(map[string]bool)}
			if previous := e.states[tick.Symbol]; previous != nil {
				state.LastPrice, state.Sequence = previous.LastPrice, previous.Sequence
				maps.Copy(state.Matches, previous.Matches)
			}
			change.States[tick.Symbol] = state
		}
		state.Sequence++
		current := rules.Observation{Price: tick.Price, Valid: true}
		for _, rule := range e.bySymbol[tick.Symbol] {
			matched, seen := state.Matches[rule.ID]
			previous := rules.Observation{Price: state.LastPrice, Valid: seen}
			next := rule.Compiled.Match(previous, current)
			state.Matches[rule.ID] = next
			if matched || !next {
				continue
			}
			if len(change.Alerts) == maxBatchAlerts {
				return ErrCapacity
			}
			values, err := json.Marshal(rule.Compiled.Values(current))
			if err != nil {
				return err
			}
			change.Alerts = append(change.Alerts, Alert{
				ID:     rule.ID + "/" + tick.Symbol + "/" + strconv.FormatInt(state.Sequence, 10),
				RuleID: rule.ID, User: rule.User, Symbol: tick.Symbol, Sequence: state.Sequence,
				TriggeredAt: tick.Time.UTC(), DetectedAt: e.now().UTC().Truncate(time.Microsecond), Values: values,
			})
		}
		state.LastTick, state.LastPrice = tick.Time.UTC(), tick.Price
	}
	e.evalNS.Add(uint64(time.Since(start)))
	if err := e.commit(ctx, change); err != nil {
		return err
	}
	e.applyStates(change.States)
	e.accepted.Add(uint64(len(ticks)))
	return nil
}

func (e *Engine) validateOrder(ticks []Tick, eval bool) error {
	lastTick := make(map[string]time.Time)
	newEvalSymbols := 0
	for i, tick := range ticks {
		last, seen := lastTick[tick.Symbol]
		if !seen {
			if state := e.states[tick.Symbol]; state != nil {
				last = state.LastTick
			} else if eval {
				newEvalSymbols++
			}
		}
		if !last.IsZero() && tick.Time.Before(last) {
			if !eval {
				e.stale.Add(1)
				return ErrStaleMarket
			}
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
		if state == nil {
			delete(e.states, symbol)
			continue
		}
		if e.states[symbol] == nil && strings.HasPrefix(symbol, rules.EvalPrefix) {
			e.evalSymbols++
		}
		e.states[symbol] = state
	}
}
