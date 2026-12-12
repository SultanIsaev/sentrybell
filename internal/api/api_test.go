package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"sentrybell/internal/daily"
	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
)

type testHistory struct{}

func (testHistory) ListAlerts(context.Context, string, *time.Time) ([]engine.Alert, error) {
	return []engine.Alert{{
		ID:          "example",
		RuleID:      "rule",
		Symbol:      "EVAL:A",
		TriggeredAt: time.Unix(1_797_000_000, 120).UTC(),
		DetectedAt:  time.Unix(1_797_000_003, 123450000).UTC(),
		Values:      json.RawMessage(`{"price":12}`),
	}}, nil
}

func TestAlertDetectionTimeIsCompatibleWithPublicEvaluator(t *testing.T) {
	handler := New(nil, testHistory{}, nil, http.NotFoundHandler(), nil, slog.Default())
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/users/alice/alerts", nil))
	var body struct {
		Alerts []struct {
			TriggeredAt string `json:"triggered_at"`
			DetectedAt  string `json:"detected_at"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(body.Alerts) != 1 {
		t.Fatalf("unexpected response %d: %s", response.Code, response.Body)
	}
	got := body.Alerts[0]
	const layout = "2006-01-02T15:04:05.000000Z"
	if _, err := time.Parse(layout, got.DetectedAt); err != nil {
		t.Fatal(err)
	}
	triggered, err := time.Parse(time.RFC3339Nano, got.TriggeredAt)
	if err != nil || triggered.Nanosecond() != 120 {
		t.Fatalf("source timestamp %q lost nanosecond precision: %v", got.TriggeredAt, err)
	}
}

type backtestRules struct{ RuleEngine }

func (backtestRules) Get(_ context.Context, user, ruleID string) (rules.Rule, error) {
	if user == "alice" && ruleID == "rule" {
		return rules.Rule{ID: ruleID, User: user}, nil
	}
	return rules.Rule{}, engine.ErrNotFound
}

type backtestFunc func(context.Context, rules.Rule, int) ([]daily.Alert, error)

func (f backtestFunc) Run(ctx context.Context, rule rules.Rule, days int) ([]daily.Alert, error) {
	return f(ctx, rule, days)
}

func TestBacktestScopesLookupAndValidatesWindow(t *testing.T) {
	var called int
	handler := New(backtestRules{}, nil, backtestFunc(func(_ context.Context, rule rules.Rule, days int) ([]daily.Alert, error) {
		called++
		if rule.User != "alice" || rule.ID != "rule" || days != 30 {
			t.Fatalf("unexpected backtest input: %v, %d", rule, days)
		}
		return []daily.Alert{{Symbol: "ABC", TriggeredAt: "2026-12-11", Values: map[string]float64{"price": 11}}}, nil
	}), http.NotFoundHandler(), nil, slog.Default())

	for _, tc := range []struct {
		path string
		want int
	}{
		{"/users/bob/rules/rule/backtest?days=30", http.StatusNotFound},
		{"/users/alice/rules/rule/backtest?days=0", http.StatusBadRequest},
		{"/users/alice/rules/rule/backtest?days=30&days=30", http.StatusBadRequest},
		{"/users/alice/rules/rule/backtest", http.StatusOK},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.path, w.Code, tc.want)
		}
		if w.Code == http.StatusOK {
			var response struct{ Alerts []daily.Alert }
			err := json.Unmarshal(w.Body.Bytes(), &response)
			if err != nil || len(response.Alerts) != 1 || response.Alerts[0].TriggeredAt != "2026-12-11" {
				t.Fatalf("invalid backtest response: %s (%v)", w.Body.String(), err)
			}
		}
	}
	if called != 1 {
		t.Fatalf("backtest ran %d times", called)
	}
}
