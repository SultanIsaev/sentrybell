package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"sentrybell/internal/engine"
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
	handler := New(nil, testHistory{}, http.NotFoundHandler(), slog.Default())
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
