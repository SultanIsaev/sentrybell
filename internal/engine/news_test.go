package engine

import (
	"testing"
	"time"
)

func TestNewsActivationAndDeletionUseRuleOwner(t *testing.T) {
	e, store := newTestEngine(t)
	now := time.Date(2026, 12, 12, 12, 40, 0, 0, time.UTC)
	e.now = func() time.Time { return now }
	live := addTestRule(t, e, `{"news":{}}`, "ABC")
	recent := addTestRule(t, e, `{"news":{"lookback_hours":24}}`, "ABC", "DEF")
	addTestRule(t, e, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`, "LIVE")

	targets, err := e.NewsTargets(t.Context())
	if err != nil || len(targets) != 2 || targets[0].Symbol != "ABC" ||
		!targets[0].Since.Equal(now.Add(-24*time.Hour)) || targets[1].Symbol != "DEF" {
		t.Fatalf("news subscriptions: %v, %v", targets, err)
	}
	if subs := e.Subscriptions(); len(subs) != 1 || subs[0] != "LIVE" {
		t.Fatalf("news leaked into price subscriptions: %v", subs)
	}
	item := NewsItem{ID: "previous", PublishedAt: now.Add(-time.Hour), Title: "Earlier news"}
	if err := e.ApplyNews(t.Context(), "ABC", item); err != nil {
		t.Fatal(err)
	}
	if len(store.news) != 1 || len(store.news[0].RuleIDs) != 1 || store.news[0].RuleIDs[0] != recent {
		t.Fatalf("only explicit lookback should see the earlier publication: %v", store.news)
	}
	if err := e.Delete(t.Context(), "alice", recent); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	item.ID, item.PublishedAt = "new", now
	if err := e.ApplyNews(t.Context(), "DEF", item); err != nil {
		t.Fatal(err)
	}
	if err := e.ApplyNews(t.Context(), "ABC", item); err != nil {
		t.Fatal(err)
	}
	if len(store.news) != 2 || len(store.news[1].RuleIDs) != 1 || store.news[1].RuleIDs[0] != live {
		t.Fatalf("deleted rule received news: %v", store.news)
	}
}
