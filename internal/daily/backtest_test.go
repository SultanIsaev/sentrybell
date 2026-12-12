package daily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"testing"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

func TestBacktestUsesPreviousDynamicOperandsAndIsolatesSymbols(t *testing.T) {
	rule, err := rules.Compile(rules.Definition{
		Name: "test", Symbols: []string{"ABC", "DEF"},
		Condition: json.RawMessage(`{"all":[
			{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}},
			{"any":[{"left":{"price":{}},"op":"gte","right":{"value":10}}]}
		]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	specs := rule.Compiled.Indicators()
	data := historyStub{
		candles: map[string][]Candle{
			"ABC": {{"2026-12-01", 10}, {"2026-12-02", 11}, {"2026-12-03", 15}, {"2026-12-04", 11}, {"2026-12-07", 13}},
			"DEF": {{"2026-12-02", 15}, {"2026-12-03", 10}, {"2026-12-07", 13}},
		},
		indicators: map[string]map[string]float64{
			"ABC": {"2026-12-01": 10, "2026-12-02": 10, "2026-12-04": 11, "2026-12-07": 12},
			"DEF": {"2026-12-02": 13, "2026-12-03": 10, "2026-12-07": 12},
		},
		expectedSpec: specs[0],
	}
	alerts, err := New(data).Run(t.Context(), rule, 3)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, alert := range alerts {
		got = append(got, alert.Symbol+"/"+alert.TriggeredAt)
	}
	if want := []string{"ABC/2026-12-07", "DEF/2026-12-07"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestBacktestPrimesRootBeforeWindowAndNeverFetchesEvalSymbols(t *testing.T) {
	rule, err := rules.Compile(rules.Definition{
		Name: "test", Symbols: []string{"ABC"},
		Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":10}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	service := New(historyStub{candles: map[string][]Candle{
		"ABC": {{"2026-12-04", 11}, {"2026-12-07", 12}, {"2026-12-08", 10}, {"2026-12-09", 11}},
	}})
	alerts, err := service.Run(t.Context(), rule, 3)
	if err != nil || len(alerts) != 1 || alerts[0].TriggeredAt != "2026-12-09" {
		t.Fatalf("got %v, %v", alerts, err)
	}
	rule.Symbols = []string{"ABC", "EVAL:X"}
	var input engine.InputError
	if _, err := New(nil).Run(t.Context(), rule, 3); !errors.As(err, &input) {
		t.Fatalf("expected invalid symbol scope, got %v", err)
	}
}

func TestBacktestSelectsSharedHistorySize(t *testing.T) {
	rule, err := rules.Compile(rules.Definition{
		Name: "test", Symbols: []string{"ABC"},
		Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name       string
		days       int
		wantPoints int
	}{
		{"fits standard history", 61, standardHistoryPoints},
		{"requires extended history", 62, extendedHistoryPoints},
		{"maximum days", MaxDays, extendedHistoryPoints},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := historyStub{
				candles:        map[string][]Candle{"ABC": {{"2026-12-07", 10}}},
				expectedSpec:   rule.Compiled.Indicators()[0],
				expectedPoints: test.wantPoints,
			}
			if _, err := New(data).Run(t.Context(), rule, test.days); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type historyStub struct {
	candles        map[string][]Candle
	indicators     map[string]map[string]float64
	expectedSpec   rules.Indicator
	expectedPoints int
}

func (s historyStub) Candles(_ context.Context, symbol string, points int, _ time.Time) (History, error) {
	if s.expectedPoints != 0 && points != s.expectedPoints {
		return History{}, fmt.Errorf("candle request has %d points, want %d", points, s.expectedPoints)
	}
	return History{Candles: s.candles[symbol]}, nil
}

func (s historyStub) Fundamentals(context.Context, string, string, []rules.Field) (map[rules.Field]float64, error) {
	return nil, errors.New("unexpected fundamental request")
}

func (s historyStub) Indicators(_ context.Context, symbol, end string, points int, specs []rules.Indicator) (map[rules.Indicator]map[string]float64, error) {
	if s.expectedPoints != 0 && points != s.expectedPoints {
		return nil, fmt.Errorf("indicator request has %d points, want %d", points, s.expectedPoints)
	}
	if len(specs) != 1 || specs[0] != s.expectedSpec || end != "2026-12-07" {
		return nil, errors.New("unexpected indicator query")
	}
	return map[rules.Indicator]map[string]float64{specs[0]: s.indicators[symbol]}, nil
}

type getFunc func(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error)

func (f getFunc) Get(ctx context.Context, endpoint string, qs url.Values, ttl time.Duration) (twelvedata.Response, error) {
	return f(ctx, endpoint, qs, ttl)
}

func TestDailyProviderFiltersOpenCandlesAndRefreshesAfterMidnight(t *testing.T) {
	at := time.Date(2026, 12, 12, 23, 59, 59, 0, time.UTC)
	response := `{"meta":{"type":"Digital Currency"},"values":[
		{"datetime":"2026-12-12","close":"11.5"},{"datetime":"2026-12-11","close":"10.25"}]}`
	p := NewProvider(getFunc(func(_ context.Context, endpoint string, query url.Values, _ time.Duration) (twelvedata.Response, error) {
		if endpoint != "time_series" || query.Get("interval") != "1day" || query.Get("symbol") != "AAA/USD" {
			t.Fatalf("unexpected series request %s %v", endpoint, query)
		}
		if end := query.Get("end_date"); end != "" {
			switch end {
			case "2026-12-11":
				return twelvedata.Response{Body: []byte(response), FetchedAt: at}, nil
			case "2026-12-12":
				return twelvedata.Response{Body: []byte(`{"values":[{"datetime":"2026-12-12","close":"12.75"},{"datetime":"2026-12-11","close":"10.25"}]}`), FetchedAt: at.Add(2 * time.Second)}, nil
			default:
				t.Fatalf("unexpected end date %q", end)
			}
		}
		return twelvedata.Response{Body: []byte(response), FetchedAt: at}, nil
	}))
	history, err := p.Candles(t.Context(), "AAA/USD", 64, at)
	if err != nil || !reflect.DeepEqual(history.Candles, []Candle{{"2026-12-11", 10.25}}) {
		t.Fatalf("open today candle leaked: %v %v", history.Candles, err)
	}
	history, err = p.Candles(t.Context(), "AAA/USD", 64, at.Add(2*time.Second))
	if err != nil || !reflect.DeepEqual(history.Candles, []Candle{{"2026-12-11", 10.25}, {"2026-12-12", 12.75}}) {
		t.Fatalf("stale candle was reused after midnight: %v %v", history.Candles, err)
	}
}

func TestEquitySameDateRequiresConfirmedRegularClose(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		at        time.Time
		market    string
		wantToday bool
	}{
		{"preopen", time.Date(2026, 12, 11, 13, 30, 0, 0, time.UTC), `[{"is_market_open":false,"time_to_open":"01:00:00"}]`, false},
		{"market open", time.Date(2026, 12, 11, 18, 30, 0, 0, time.UTC), `[{"is_market_open":true,"time_to_open":"00:00:00"}]`, false},
		{"closed", time.Date(2026, 12, 11, 21, 30, 0, 0, time.UTC), `[{"is_market_open":false,"time_to_open":"65:00:00"}]`, true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			p := NewProvider(getFunc(func(_ context.Context, endpoint string, query url.Values, _ time.Duration) (twelvedata.Response, error) {
				if endpoint == "market_state" {
					if query.Get("code") != "XNGS" {
						t.Fatalf("expected MIC filter, got %v", query)
					}
					return twelvedata.Response{Body: []byte(scenario.market), FetchedAt: scenario.at}, nil
				}
				if endpoint != "time_series" {
					t.Fatalf("unexpected endpoint %s", endpoint)
				}
				current := "11"
				if query.Get("end_date") == "2026-12-11" {
					current = "12"
				}
				return twelvedata.Response{
					FetchedAt: scenario.at,
					Body: []byte(`{"meta":{"type":"Common Stock","exchange_timezone":"America/New_York","mic_code":"XNGS"},"values":[
						{"datetime":"2026-12-11","close":"` + current + `"},{"datetime":"2026-12-10","close":10}]}`),
				}, nil
			}))
			history, err := p.Candles(t.Context(), "ABC", 64, scenario.at)
			want := []Candle{{"2026-12-10", 10}}
			if scenario.wantToday {
				want = append(want, Candle{"2026-12-11", 12})
			}
			if err != nil || !reflect.DeepEqual(history.Candles, want) {
				t.Fatalf("got %v, %v, want %v", history.Candles, err, want)
			}
		})
	}
}
