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

func TestNewsDedupAcrossRulesSymbolsAndStoreReopen(t *testing.T) {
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
	t.Cleanup(e.Close)
	user := "news-test-" + rand.Text()
	other := user + "-other"
	symbol := "NEWS-" + rand.Text()
	second := symbol + "-B"
	for _, userID := range []string{user, other} {
		symbols := []string{symbol}
		if userID == user {
			symbols = append(symbols, second)
		}
		rule, err := rules.Compile(rules.Definition{Name: "news", Symbols: symbols, Condition: json.RawMessage(`{"news":{"lookback_hours":1}}`)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.Create(t.Context(), userID, rule); err != nil {
			t.Fatal(err)
		}
	}
	item := engine.NewsItem{ID: "same-release", PublishedAt: time.Now().Add(-time.Minute), Title: "Test"}
	for range 2 {
		for _, target := range []string{symbol, second} {
			if err := e.ApplyNews(t.Context(), target, item); err != nil {
				t.Fatal(err)
			}
		}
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
	t.Cleanup(e.Close)
	defer e.Close()
	if err := e.ApplyNews(t.Context(), symbol, item); err != nil {
		t.Fatal(err)
	}
	item.ID = "different-release-same-timestamp"
	if err := e.ApplyNews(t.Context(), symbol, item); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, check := range []struct {
		user string
		want int
	}{{user, 3}, {other, 2}} {
		alerts, err := store.ListAlerts(t.Context(), check.user, nil)
		if err != nil || len(alerts) != check.want {
			t.Fatalf("got %d alerts, want %d: %v", len(alerts), check.want, err)
		}
		for _, alert := range alerts {
			if seen[alert.ID] || !item.PublishedAt.Equal(alert.TriggeredAt) {
				t.Fatalf("duplicate identity or lost publication time: %+v", alert)
			}
			seen[alert.ID] = true
		}
	}
}
