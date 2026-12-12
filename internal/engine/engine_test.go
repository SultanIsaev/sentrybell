package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"sentrybell/internal/rules"
)

type memoryStore struct {
	rules  map[string]rules.Rule
	states map[string]*SymbolState
	alerts []Alert
	news   []NewsWrite
	fail   error
}

func (m *memoryStore) Load(context.Context) ([]rules.Rule, map[string]*SymbolState, error) {
	definitions := make([]rules.Rule, 0, len(m.rules))
	for _, rule := range m.rules {
		definitions = append(definitions, rule)
	}
	states := make(map[string]*SymbolState, len(m.states))
	for symbol, state := range m.states {
		states[symbol] = state
	}
	return definitions, states, nil
}

func (m *memoryStore) Apply(_ context.Context, change Change) ([]Alert, error) {
	if m.fail != nil {
		return nil, m.fail
	}
	if change.Create != nil {
		m.rules[change.Create.ID] = *change.Create
	}
	if change.Delete != nil {
		delete(m.rules, change.Delete.ID)
	}
	for symbol, state := range change.States {
		if state == nil {
			delete(m.states, symbol)
		} else {
			m.states[symbol] = state
		}
	}
	m.alerts = append(m.alerts, change.Alerts...)
	if change.News != nil {
		m.news = append(m.news, *change.News)
	}
	return change.Alerts, nil
}

func newTestEngine(t *testing.T) (*Engine, *memoryStore) {
	t.Helper()
	store := &memoryStore{rules: make(map[string]rules.Rule), states: make(map[string]*SymbolState)}
	e, err := New(t.Context(), store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	return e, store
}

func addTestRule(t *testing.T, e *Engine, condition string, symbols ...string) string {
	t.Helper()
	def := rules.Definition{Name: "test", Symbols: symbols, Condition: json.RawMessage(condition)}
	rule, err := rules.Compile(def)
	if err != nil {
		t.Fatal(err)
	}
	id, err := e.Create(t.Context(), "alice", rule)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func observe(symbol string, price float64, ns int) Tick {
	return Tick{Symbol: symbol, Price: price, Time: time.Unix(1_797_000_000, int64(ns)).UTC()}
}

func TestCrossingEqualityAndEqualTimestamps(t *testing.T) {
	e, repo := newTestEngine(t)
	up := addTestRule(t, e, `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`, "EVAL:X")
	down := addTestRule(t, e, `{"left":{"price":{}},"op":"crosses_below","right":{"value":10}}`, "EVAL:X")
	ticks := []Tick{
		observe("EVAL:X", 11, 120), observe("EVAL:X", 10, 120), observe("EVAL:X", 9, 120),
		observe("EVAL:X", 10, 120), observe("EVAL:X", 11, 120),
		observe("EVAL:X", 9, 120), observe("EVAL:X", 11, 120),
	}
	if err := e.ApplyEval(t.Context(), ticks); err != nil {
		t.Fatal(err)
	}
	var got []string
	var sequences []int64
	ids := make(map[string]bool)
	for _, alert := range repo.alerts {
		got = append(got, alert.RuleID)
		sequences = append(sequences, alert.Sequence)
		if ids[alert.ID] || alert.TriggeredAt.Nanosecond() != 120 {
			t.Fatalf("invalid firing identity or timestamp: %+v", alert)
		}
		ids[alert.ID] = true
	}
	if !reflect.DeepEqual(got, []string{down, up, down, up}) ||
		!reflect.DeepEqual(sequences, []int64{3, 5, 6, 7}) {
		t.Fatalf("rule IDs %v with sequences %v", got, sequences)
	}
}

func TestNestedConditionsRestoreAndIsolateSymbols(t *testing.T) {
	e, repo := newTestEngine(t)
	id := addTestRule(t, e, `{"any":[
		{"left":{"price":{}},"op":"gt","right":{"value":20}},
		{"all":[
			{"left":{"value":10},"op":"crosses_above","right":{"price":{}}},
			{"left":{"price":{}},"op":"gte","right":{"value":5}}
		]}
	]}`, "EVAL:X", "EVAL:Y")
	if err := e.ApplyEval(t.Context(), []Tick{
		observe("EVAL:X", 21, 100), observe("EVAL:Y", 9, 100),
	}); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(t.Context(), repo, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restarted.Close)
	if err := restarted.ApplyEval(t.Context(), []Tick{
		observe("EVAL:X", 22, 200), // Still true after restart.
		observe("EVAL:X", 10, 300),
		observe("EVAL:X", 9, 400), // Previous right equals 10.
		observe("EVAL:Y", 11, 200),
		observe("EVAL:Y", 9, 300),
	}); err != nil {
		t.Fatal(err)
	}
	if len(repo.alerts) != 3 || repo.alerts[0].Sequence != 1 || repo.alerts[1].Sequence != 4 ||
		repo.alerts[2].Symbol != "EVAL:Y" || repo.alerts[2].RuleID != id {
		t.Fatalf("unexpected alerts: %+v", repo.alerts)
	}
	if err := restarted.Delete(t.Context(), "bob", id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-user delete: %v", err)
	}
	if actual := restarted.Subscriptions(); len(actual) != 0 {
		t.Fatalf("eval subscriptions: %v", actual)
	}
}

func TestRejectedBatchAndStorageFailureLeaveCheckpointsUnchanged(t *testing.T) {
	e, repo := newTestEngine(t)
	addTestRule(t, e, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`, "EVAL:X", "EVAL:Y")
	initial := []Tick{observe("EVAL:X", 9, 200), observe("EVAL:Y", 9, 200)}
	if err := e.ApplyEval(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	batch := []Tick{observe("EVAL:X", 11, 300), observe("EVAL:Y", 11, 100)}
	var orderError InputError
	if err := e.ApplyEval(t.Context(), batch); !errors.As(err, &orderError) {
		t.Fatalf("out-of-order batch returned %v", err)
	}
	repo.fail = errors.New("injected write failure")
	batch[1] = observe("EVAL:Y", 11, 300)
	if err := e.ApplyEval(t.Context(), batch); !errors.Is(err, repo.fail) {
		t.Fatalf("failed commit returned %v", err)
	}
	if len(repo.alerts) != 0 || repo.states["EVAL:X"].Sequence != 1 || e.states["EVAL:Y"].Sequence != 1 {
		t.Fatal("failed batch advanced evaluation")
	}
	repo.fail = nil
	if err := e.ApplyEval(t.Context(), batch); err != nil || len(repo.alerts) != 2 {
		t.Fatalf("retry did not fire both symbols: %v, %v", err, repo.alerts)
	}
}

func TestOverlappingBatchesRevalidateUnderOwnership(t *testing.T) {
	e, repo := newTestEngine(t)
	addTestRule(t, e, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "EVAL:X")
	batches := [][]Tick{
		{observe("EVAL:X", 1, 100), observe("EVAL:X", 2, 400)},
		{observe("EVAL:X", 3, 200), observe("EVAL:X", 4, 500)},
	}
	start := make(chan struct{})
	results := make(chan error, len(batches))
	var workers sync.WaitGroup
	for _, batch := range batches {
		workers.Go(func() {
			<-start
			results <- e.ApplyEval(t.Context(), batch)
		})
	}
	close(start)
	workers.Wait()
	close(results)
	success, rejected := 0, 0
	for err := range results {
		var input InputError
		switch {
		case err == nil:
			success++
		case errors.As(err, &input):
			rejected++
		default:
			t.Fatal(err)
		}
	}
	if success != 1 || rejected != 1 || repo.states["EVAL:X"].Sequence != 2 || len(repo.alerts) != 1 {
		t.Fatalf("success=%d rejected=%d state=%+v alerts=%+v", success, rejected, repo.states, repo.alerts)
	}
}

func TestUnknownCommitClosesAdmission(t *testing.T) {
	e, repo := newTestEngine(t)
	repo.fail = ErrCommitUnknown
	tick := observe("EVAL:X", 10, 100)
	if err := e.ApplyEval(t.Context(), []Tick{tick}); !errors.Is(err, ErrCommitUnknown) {
		t.Fatal(err)
	}
	select {
	case <-e.Failed():
	default:
		t.Fatal("uncertain commit did not signal restart")
	}
	if err := e.ApplyEval(t.Context(), []Tick{tick}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("admission after uncertain commit: %v", err)
	}
}

func TestFullWaitingRoomRejectsWork(t *testing.T) {
	e, repo := newTestEngine(t)
	for range cap(e.waiters) {
		e.waiters <- struct{}{}
	}
	if err := e.ApplyEval(t.Context(), []Tick{observe("EVAL:X", 1, 100)}); !errors.Is(err, ErrBusy) {
		t.Fatalf("full waiting room: %v", err)
	}
	if e.Stats().Busy != 1 || len(repo.states) != 0 {
		t.Fatal("queue rejection changed state or was not counted")
	}
}
