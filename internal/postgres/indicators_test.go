package postgres

import (
	"crypto/rand"
	"encoding/json"
	"os"
	"testing"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
)

func TestIndicatorCheckpointSurvivesStoreReopen(t *testing.T) {
	dsn := os.Getenv("SENTRYBELL_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set SENTRYBELL_TEST_DATABASE_URL to use a disposable PostgreSQL database")
	}
	store, err := Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if store != nil {
			store.Close()
		}
	}()
	e, err := engine.New(t.Context(), store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if e != nil {
			e.Close()
		}
	}()
	user, symbol := "indicator-"+rand.Text(), "EVAL:INDICATOR-"+rand.Text()
	rule, err := rules.Compile(rules.Definition{
		Name: "stream ema", Symbols: []string{symbol},
		Condition: json.RawMessage(`{"left":{"indicator":{"name":"ema","interval":"1min","time_period":2}},"op":"gte","right":{"value":4}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Create(t.Context(), user, rule); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	if err := e.ApplyEval(t.Context(), []engine.Tick{
		{Symbol: symbol, Price: 3, Time: base},
		{Symbol: symbol, Price: 2, Time: base.Add(time.Minute)},
		{Symbol: symbol, Price: 5, Time: base.Add(time.Minute + time.Second)},
	}); err != nil {
		t.Fatal(err)
	}
	e.Close()
	store.Close()
	store, err = Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	e, err = engine.New(t.Context(), store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	boundary := engine.Tick{Symbol: symbol, Price: 9, Time: base.Add(2*time.Minute + 21*time.Nanosecond)}
	if err := e.ApplyEval(t.Context(), []engine.Tick{boundary, boundary}); err != nil {
		t.Fatal(err)
	}
	alerts, err := store.ListAlerts(t.Context(), user, nil)
	if err != nil || len(alerts) != 1 || !alerts[0].TriggeredAt.Equal(boundary.Time) {
		t.Fatalf("restored EMA and open candle were not applied exactly once: %+v, %v", alerts, err)
	}
}
