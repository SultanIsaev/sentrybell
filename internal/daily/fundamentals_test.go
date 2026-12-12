package daily

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"

	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

func TestGenericFundamentalPathsGroupEndpointsAndKeepMissingDistinct(t *testing.T) {
	calls := make(map[string]int)
	p := NewProvider(getFunc(func(_ context.Context, endpoint string, qs url.Values, ttl time.Duration) (twelvedata.Response, error) {
		calls[endpoint]++
		if qs.Get("symbol") != "ABC" || qs.Get("exchange") != "NYSE" || ttl != 18*time.Hour {
			t.Fatalf("unexpected fundamental request %s %v ttl=%s", endpoint, qs, ttl)
		}
		switch endpoint {
		case "earnings":
			return twelvedata.Response{Body: []byte(`{"earnings":[{"eps_actual":"2.2","eps_estimate":0},null,{"eps_actual":4.05}]}`)}, nil
		case "income_statement/consolidated":
			return twelvedata.Response{Body: []byte(`{"reports":[{"sales":1234567890,"ratio":"NaN"}],"numeric_keys":{"0":2.5}}`)}, nil
		case "statistics":
			return twelvedata.Response{}, twelvedata.ResponseError{Code: http.StatusNotFound}
		default:
			t.Fatalf("unexpected endpoint %s", endpoint)
			return twelvedata.Response{}, nil
		}
	}))
	fields := []rules.Field{
		"earnings.earnings.0.eps_actual", "earnings.earnings.0.eps_estimate", "earnings.earnings.1.eps_actual",
		"earnings.earnings.2.eps_actual", "earnings.earnings.99.eps_actual", "earnings.earnings.18446744073709551616.eps_actual",
		"income_statement/consolidated.reports.0.sales", "income_statement/consolidated.reports.0.ratio",
		"income_statement/consolidated.numeric_keys.0", "statistics.market_cap", "statistics.other",
	}
	snapshot, err := p.Fundamentals(t.Context(), "ABC:NYSE", "Common Stock", fields)
	want := map[rules.Field]float64{
		fields[0]: 2.2, fields[1]: 0, fields[3]: 4.05, fields[6]: 1234567890, fields[8]: 2.5,
	}
	if err != nil || !reflect.DeepEqual(snapshot, want) {
		t.Fatalf("got %v, %v; want %v", snapshot, err, want)
	}
	for endpoint, count := range calls {
		if count != 1 {
			t.Fatalf("queried endpoint %s %d times", endpoint, count)
		}
	}
}

func TestFundamentalPathsSupportOptionalEndpointWrapper(t *testing.T) {
	p := NewProvider(getFunc(func(_ context.Context, endpoint string, _ url.Values, _ time.Duration) (twelvedata.Response, error) {
		if endpoint != "statistics" {
			t.Fatalf("unexpected endpoint %s", endpoint)
		}
		return twelvedata.Response{Body: []byte(`{"market_cap":null,"statistics":{"market_cap":100,"valuations_metrics":{"trailing_pe":21}}}`)}, nil
	}))
	short := rules.Field("statistics.valuations_metrics.trailing_pe")
	explicit := rules.Field("statistics.statistics.valuations_metrics.trailing_pe")
	missing := rules.Field("statistics.market_cap")
	snapshot, err := p.Fundamentals(t.Context(), "ABC", "Common Stock", []rules.Field{short, explicit, missing})
	if err != nil || len(snapshot) != 2 || snapshot[short] != 21 || snapshot[explicit] != 21 {
		t.Fatalf("unexpected wrapper resolution: %v, %v", snapshot, err)
	}
}

func TestFundEarningsUnavailableWithoutBlockingFundStatistics(t *testing.T) {
	p := NewProvider(getFunc(func(_ context.Context, endpoint string, _ url.Values, _ time.Duration) (twelvedata.Response, error) {
		if endpoint != "statistics" {
			t.Fatalf("fund queried issuer earnings: %s", endpoint)
		}
		return twelvedata.Response{Body: []byte(`{"statistics":{"fund_yield":2.4}}`)}, nil
	}))
	snapshot, err := p.Fundamentals(t.Context(), "FUND", "ETF", []rules.Field{"earnings.earnings.0.eps_actual", "statistics.statistics.fund_yield"})
	if err != nil || len(snapshot) != 1 || snapshot["statistics.statistics.fund_yield"] != 2.4 {
		t.Fatalf("unexpected fund snapshot: %v, %v", snapshot, err)
	}
}

func TestFundamentalProviderFailureIsNotMissingData(t *testing.T) {
	failure := twelvedata.RateLimitError{RetryAt: time.Unix(1_797_000_000, 0).UTC()}
	p := NewProvider(getFunc(func(_ context.Context, _ string, _ url.Values, _ time.Duration) (twelvedata.Response, error) {
		return twelvedata.Response{}, failure
	}))
	_, err := p.Fundamentals(t.Context(), "ABC", "Common Stock", []rules.Field{"earnings.earnings.0.eps"})
	if !errors.Is(err, failure) {
		t.Fatalf("provider outage became a missing value: %v", err)
	}
}

type snapshotHistory struct {
	historyStub
	calls map[string]int
}

func (s snapshotHistory) Fundamentals(_ context.Context, symbol, _ string, fields []rules.Field) (map[rules.Field]float64, error) {
	s.calls[symbol]++
	if symbol == "ABC" {
		return map[rules.Field]float64{fields[0]: 11, fields[1]: 10}, nil
	}
	return nil, nil
}

func TestBacktestUsesOneFundamentalSnapshotPerSymbolForEntireWindow(t *testing.T) {
	rule, err := rules.Compile(rules.Definition{
		Name: "test", Symbols: []string{"ABC", "DEF"},
		Condition: json.RawMessage(`{"all":[
			{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}},
			{"left":{"price":{}},"op":"crosses_above","right":{"field":"earnings.earnings.0.eps_actual"}}
		]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	candles := []Candle{{"2026-12-01", 11}, {"2026-12-02", 12}, {"2026-12-03", 10}, {"2026-12-04", 13}}
	data := snapshotHistory{historyStub: historyStub{candles: map[string][]Candle{"ABC": candles, "DEF": candles}}, calls: make(map[string]int)}
	alerts, err := New(data).Run(t.Context(), rule, 3)
	if err != nil || len(alerts) != 2 || alerts[0].Symbol != "ABC" || alerts[1].Symbol != "ABC" ||
		alerts[0].TriggeredAt != "2026-12-02" || alerts[1].TriggeredAt != "2026-12-04" {
		t.Fatalf("unexpected snapshot results: %v, %v", alerts, err)
	}
	if data.calls["ABC"] != 1 || data.calls["DEF"] != 1 {
		t.Fatalf("snapshot queries: %v", data.calls)
	}
}
