package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"sentrybell/internal/indicator"
	"sentrybell/internal/rules"
)

func candleTick(symbol string, price float64, offset time.Duration) Tick {
	return Tick{Symbol: symbol, Price: price, Time: time.Date(2026, 12, 12, 13, 30, 0, 0, time.UTC).Add(offset)}
}

func TestStreamClosesCandlesBeforeEvaluatingTheBoundaryTick(t *testing.T) {
	e, repo := newTestEngine(t)
	id := addTestRule(t, e, `{"all":[
		{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":3}},
		{"left":{"price":{}},"op":"gte","right":{"value":8}}
	]}`, "EVAL:X")

	boundary := candleTick("EVAL:X", 8, 2*time.Minute+2*time.Nanosecond)
	ticks := []Tick{
		candleTick("EVAL:X", 1, 0), candleTick("EVAL:X", 3, 5*time.Second),
		candleTick("EVAL:X", 10, time.Minute), candleTick("EVAL:X", 5, time.Minute+10*time.Second),
	}
	if err := e.ApplyEval(t.Context(), ticks); err != nil {
		t.Fatal(err)
	}
	if len(repo.alerts) != 0 {
		t.Fatal("an open candle was fed into the indicator")
	}
	if err := e.ApplyEval(t.Context(), []Tick{
		boundary, candleTick("EVAL:X", 9, 2*time.Minute+2*time.Nanosecond),
		candleTick("EVAL:X", 7, 2*time.Minute+time.Second), candleTick("EVAL:X", 8, 2*time.Minute+time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if len(repo.alerts) != 2 || repo.alerts[0].RuleID != id || !repo.alerts[0].TriggeredAt.Equal(boundary.Time) {
		t.Fatalf("unexpected alerts: %+v", repo.alerts)
	}
	var values struct {
		Comparisons [][2]float64 `json:"comparisons"`
	}
	if err := json.Unmarshal(repo.alerts[0].Values, &values); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(values.Comparisons, [][2]float64{{4, 3}, {8, 8}}) {
		t.Fatalf("unexpected alert operands: %+v", values)
	}
}

func TestIndicatorCrossingUsesPreviousClosedValueAndRejectDoesNotAdvance(t *testing.T) {
	e, repo := newTestEngine(t)
	addTestRule(t, e, `{
	  "left":{"price":{}},"op":"crosses_above",
	  "right":{"indicator":{"name":"sma","interval":"5min","time_period":1}}
	}`, "EVAL:X")

	initial := []Tick{
		candleTick("EVAL:X", 10, 0),
		candleTick("EVAL:X", 9, 5*time.Minute),
		candleTick("EVAL:X", 8, 7*time.Minute),
		candleTick("EVAL:Y", 1, 11*time.Minute),
	}
	if err := e.ApplyEval(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	fires := candleTick("EVAL:X", 9, 10*time.Minute)
	var input InputError
	if err := e.ApplyEval(t.Context(), []Tick{fires, candleTick("EVAL:Y", 2, 10*time.Minute)}); !errors.As(err, &input) {
		t.Fatalf("wanted atomic rejection, got %v", err)
	}
	if len(repo.alerts) != 0 || !repo.states["EVAL:X"].Indicators["5min"].Current.Start.Equal(initial[1].Time) {
		t.Fatalf("rejected batch changed state: %+v", repo.states["EVAL:X"])
	}
	if err := e.ApplyEval(t.Context(), []Tick{fires}); err != nil || len(repo.alerts) != 1 {
		t.Fatalf("crossing did not use both previous operands: %+v, %v", repo.alerts, err)
	}
}

type testWarmer struct {
	calls []string
	data  []indicator.Candle
}

func (w *testWarmer) Warm(_ context.Context, symbol, interval string, _ int) ([]indicator.Candle, error) {
	w.calls = append(w.calls, symbol+"/"+interval)
	return w.data, nil
}

func TestMarketWarmupUsesOnlyBarsClosedBeforeFirstSourceTick(t *testing.T) {
	store := &memoryStore{rules: make(map[string]rules.Rule), states: make(map[string]*SymbolState)}
	first := candleTick("BTC/USD", 99, 2*time.Hour)
	first.Time = first.Time.Truncate(time.Hour)
	warm := &testWarmer{data: []indicator.Candle{
		{Start: first.Time.Add(-2 * time.Hour), Close: 8},
		{Start: first.Time.Add(-time.Hour), Close: 10},
		{Start: first.Time, Close: 999},
	}}
	e, err := New(t.Context(), store, nil, warm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	addTestRule(t, e, `{
	  "left":{"indicator":{"name":"sma","interval":"1h","time_period":2}},
	  "op":"lt","right":{"value":10}
	}`, "BTC/USD", "EVAL:SYNTH")
	if err := e.ApplyMarket(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if len(store.alerts) != 1 || store.alerts[0].Symbol != "BTC/USD" {
		t.Fatalf("closed historical bars did not warm the first live tick: %+v", store.alerts)
	}
	if !reflect.DeepEqual(warm.calls, []string{"BTC/USD/1h"}) {
		t.Fatalf("unexpected warm-up requests: %v", warm.calls)
	}
	if err := e.ApplyEval(t.Context(), []Tick{candleTick("EVAL:SYNTH", 1, 0)}); err != nil || len(store.alerts) != 1 {
		t.Fatalf("synthetic rule used market warm-up: %+v, %v", store.alerts, err)
	}
}
