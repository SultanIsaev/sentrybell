package engine

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"sentrybell/internal/rules"
)

func BenchmarkNoFiringMarketTick(b *testing.B) {
	for _, size := range []int{32, 1024} {
		b.Run(fmt.Sprintf("rules=%d", size), func(b *testing.B) {
			store := &memoryStore{rules: make(map[string]rules.Rule), states: make(map[string]*SymbolState)}
			e, err := New(b.Context(), store, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(e.Close)
			for index := range size {
				rule, err := rules.Compile(rules.Definition{
					Name:    "threshold",
					Symbols: []string{"BENCH"},
					Condition: json.RawMessage(fmt.Sprintf(
						`{"left":{"price":{}},"op":"crosses_above","right":{"value":%d}}`, index+100)),
				})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := e.Create(b.Context(), fmt.Sprintf("bench-%d", index%32), rule); err != nil {
					b.Fatal(err)
				}
			}
			tick := Tick{Symbol: "BENCH", Price: 10, Time: time.Unix(1_797_000_000, 0).UTC()}
			if err := e.ApplyMarket(b.Context(), tick); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				tick.Price = 10 + float64(i%2)
				if err := e.ApplyMarket(b.Context(), tick); err != nil {
					b.Fatal(err)
				}
			}
			if len(store.alerts) != 0 {
				b.Fatal("thresholds outside swept range fired")
			}
		})
	}
}

func BenchmarkStableAlertID(b *testing.B) {
	b.ReportAllocs()
	for i := int64(0); b.Loop(); i++ {
		_ = makeAlertID("FHX5M7QBJUQEQAZREPKC5SHAFK", "EUR/USD", i)
	}
}

func BenchmarkThresholdMatcherNoFiring(b *testing.B) {
	var matcher symbolMatcher
	for i := range 1024 {
		rule, err := rules.Compile(rules.Definition{
			Name: "threshold", Symbols: []string{"BENCH"},
			Condition: json.RawMessage(fmt.Sprintf(
				`{"left":{"price":{}},"op":"crosses_above","right":{"value":%d}}`, i+100)),
		})
		if err != nil {
			b.Fatal(err)
		}
		rule.ID = fmt.Sprint(i)
		rule.CrossingStart = map[string]int64{"BENCH": 1}
		matcher.add("BENCH", &rule, nil)
	}
	state := &SymbolState{}
	tick := Tick{Symbol: "BENCH", Time: time.Unix(1_797_000_000, 0).UTC()}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		tick.Price = 10 + float64(i%2)
		if alerts, err := matchTick(state, &matcher, tick, nil, time.Now); err != nil || len(alerts) != 0 {
			b.Fatalf("out-of-range thresholds matched: %v, %v", alerts, err)
		}
	}
}

func BenchmarkStaticThresholdNoFiring(b *testing.B) {
	var matcher symbolMatcher
	for i := range 1024 {
		rule, err := rules.Compile(rules.Definition{
			Name: "price threshold", Symbols: []string{"BENCH"},
			Condition: json.RawMessage(fmt.Sprintf(
				`{"left":{"price":{}},"op":"gt","right":{"value":%d}}`, i+100)),
		})
		if err != nil {
			b.Fatal(err)
		}
		rule.ID = fmt.Sprint(i)
		rule.CrossingStart = map[string]int64{"BENCH": 1}
		matcher.add("BENCH", &rule, nil)
	}
	tick := Tick{Symbol: "BENCH", Price: 10, Time: time.Unix(1_797_000_000, 0).UTC()}
	state := &SymbolState{}
	if alerts, err := matchTick(state, &matcher, tick, nil, time.Now); err != nil || len(alerts) != 0 {
		b.Fatalf("initial price matched: %v, %v", alerts, err)
	}
	matcher.commitInitialObservations(state.Sequence)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		tick.Price = 10 + float64(i%2)
		if alerts, err := matchTick(state, &matcher, tick, nil, time.Now); err != nil || len(alerts) != 0 {
			b.Fatalf("out-of-range thresholds matched: %v, %v", alerts, err)
		}
	}
}
