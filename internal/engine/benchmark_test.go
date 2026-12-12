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
			e, err := New(b.Context(), store, nil)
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
