package daily

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

const (
	refreshStockMeta    = `{"type":"Common Stock","exchange_timezone":"America/New_York","mic_code":"XNGS"}`
	refreshSMACatalog   = `{"data":{"sma":{"enable":true,"parameters":{"time_period":{}},"output_values":{"sma":{}}}}}`
	refreshMarketClosed = `[{"is_market_open":false,"time_to_open":"17:00:00"}]`
)

func TestRefreshTargetsShareRESTAcrossThousandsOfInstruments(t *testing.T) {
	const (
		users   = 256
		symbols = 2048
	)
	const earnings = rules.Field("earnings.earnings.0.eps_actual")
	fields := []rules.Field{"statistics.market_cap", "statistics.trailing_pe", earnings, "statistics.market_cap"}
	definitions := make([]rules.Rule, 0, users)
	for i := range users {
		tickers := make([]string, 32)
		for j := range tickers {
			tickers[j] = fmt.Sprintf("STOCK%04d", (i*8+j)%symbols)
		}
		definition := refreshTestRule(t, tickers, fields[i%len(fields)])
		definition.User = fmt.Sprintf("trader-%d", i)
		definitions = append(definitions, definition)
	}

	const day = "2026-12-15"
	upstream := &refreshTestREST{
		clock: time.Date(2026, 12, 15, 22, 30, 0, 0, time.UTC),
		fetch: func(endpoint string, query url.Values) string {
			switch endpoint {
			case "time_series":
				if query.Get("interval") != "1day" {
					t.Errorf("expected daily data, got %v", query)
				}
				if end := query.Get("end_date"); end == "" {
					if query.Get("outputsize") != "1" {
						t.Errorf("instrument discovery requested extra candles: %v", query)
					}
					return `{"meta":` + refreshStockMeta + `}`
				} else if end != day {
					t.Errorf("daily price query end date %q, want %q", end, day)
				}
				return refreshTestCandle(day, "close", 12)
			case "market_state":
				if query.Get("code") != "XNGS" {
					t.Errorf("unexpected market query %v", query)
				}
				return refreshMarketClosed
			case "technical_indicators":
				return refreshSMACatalog
			case "sma":
				if query.Get("time_period") != "20" || query.Get("end_date") != day {
					t.Errorf("unexpected SMA query %v", query)
				}
				return refreshTestCandle(day, "sma", 10)
			case "statistics":
				return `{"market_cap":100,"trailing_pe":20}`
			case "earnings":
				return `{"earnings":[{"eps_actual":3}]}`
			default:
				t.Errorf("unexpected endpoint %q", endpoint)
				return "{}"
			}
		},
	}
	snapshots := &Snapshots{rest: upstream, store: &refreshTestStore{}, now: upstream.now}
	refresher := &Refresher{data: NewProvider(snapshots), now: upstream.now, logger: slog.New(slog.DiscardHandler)}
	targets := refreshTargets(definitions)
	if len(targets) != symbols {
		t.Fatalf("%d users yielded %d refresh targets, want %d", users, len(targets), symbols)
	}
	for _, target := range targets {
		if len(target.indicators) != 1 || len(target.fields) != 2 || !slices.Contains(target.fields, earnings) {
			t.Fatalf("refresh plan for %s does not merge rule dependencies: indicators=%v fields=%v", target.symbol, target.indicators, target.fields)
		}
	}
	refresher.runRound(t.Context(), targets)
	coldCalls := upstream.fetches()
	refresher.runRound(t.Context(), targets)
	if stats := refresher.Stats(); stats.Completed != 2*symbols || stats.Failed != 0 {
		t.Fatalf("two refresh rounds: %+v", stats)
	}
	if warmCalls := upstream.fetches(); warmCalls != coldCalls {
		t.Fatalf("warm sweep spent %d extra calls", warmCalls-coldCalls)
	}
	for endpoint, want := range map[string]int{
		"time_series": 2 * symbols, "sma": symbols, "statistics": symbols, "earnings": symbols,
		"market_state": 1, "technical_indicators": 1,
	} {
		if got := upstream.calls[endpoint]; got != want {
			t.Errorf("%s fetched %d times, want %d", endpoint, got, want)
		}
	}
}

func TestRefreshKeepsLatestTradingDayAndFreshFundamentals(t *testing.T) {
	const field = rules.Field("statistics.market_cap")
	definition := refreshTestRule(t, []string{"STOCK"}, field)
	targets := refreshTargets([]rules.Rule{definition})
	if len(targets) != 1 {
		t.Fatalf("refresh plan has %d targets, want 1", len(targets))
	}
	const open = `[{"is_market_open":true,"time_to_open":"00:00:00"}]`
	var latest, market string
	var fundamental float64
	upstream := &refreshTestREST{fetch: func(endpoint string, query url.Values) string {
		switch endpoint {
		case "time_series":
			if end := query.Get("end_date"); end == "" {
				return `{"meta":` + refreshStockMeta + `}`
			} else if end < latest {
				t.Errorf("price end date %s excludes last trading day %s", end, latest)
			} else if market == open && end >= "2026-12-14" {
				return `{"values":[{"datetime":"2026-12-14","close":1000},{"datetime":"2026-12-11","close":12}]}`
			}
			return refreshTestCandle(latest, "close", 12)
		case "market_state":
			return market
		case "technical_indicators":
			return refreshSMACatalog
		case "sma":
			if end := query.Get("end_date"); end != latest {
				t.Errorf("SMA ends on %s, want actual trading day %s", end, latest)
			}
			return refreshTestCandle(latest, "sma", 10)
		case "statistics":
			return fmt.Sprintf(`{"market_cap":%g}`, fundamental)
		default:
			t.Errorf("unexpected endpoint %q", endpoint)
			return "{}"
		}
	}}
	store := &refreshTestStore{}
	scenarios := []struct {
		name, latest, market string
		at                   time.Time
	}{
		{"Friday after close", "2026-12-11", `[{"is_market_open":false,"time_to_open":"65:00:00"}]`, time.Date(2026, 12, 11, 21, 30, 0, 0, time.UTC)},
		{"Saturday", "2026-12-11", `[{"is_market_open":false,"time_to_open":"40:00:00"}]`, time.Date(2026, 12, 12, 22, 30, 0, 0, time.UTC)},
		{"Monday before close", "2026-12-11", open, time.Date(2026, 12, 14, 20, 30, 0, 0, time.UTC)},
		{"Monday after close", "2026-12-14", refreshMarketClosed, time.Date(2026, 12, 14, 22, 30, 0, 0, time.UTC)},
	}
	for i, scenario := range scenarios {
		upstream.clock, latest, market = scenario.at, scenario.latest, scenario.market
		if i < 3 {
			fundamental = float64(i + 100)
		}
		// Recreate the services using the same store so dated data is shared
		// across a restart as well as across users and the refresh worker.
		snapshots := &Snapshots{rest: upstream, store: store, now: upstream.now}
		provider := NewProvider(snapshots)
		refresher := &Refresher{data: provider, now: upstream.now}
		backtester := &Backtester{data: provider, now: upstream.now}
		if err := refresher.refresh(t.Context(), targets[0]); err != nil {
			t.Fatalf("%s: %v", scenario.name, err)
		}
		if got := upstream.calls["sma"]; i == 1 && got != 1 {
			t.Errorf("%s: %d SMA fetches for one trading day", scenario.name, got)
		}
		fetches := upstream.fetches()
		alerts, err := backtester.Run(t.Context(), definition, 30)
		if err != nil || len(alerts) != 1 || alerts[0].TriggeredAt != latest {
			t.Fatalf("%s: backtest returned %+v, %v, want one alert on %s", scenario.name, alerts, err, latest)
		}
		wire, err := json.Marshal(alerts[0].Values)
		if err != nil {
			t.Fatal(err)
		}
		var values struct{ Comparisons [][2]float64 }
		if err := json.Unmarshal(wire, &values); err != nil {
			t.Fatal(err)
		}
		want := [][2]float64{{12, 10}, {fundamental, 0}}
		if !slices.Equal(values.Comparisons, want) {
			t.Errorf("%s: operands got %v, want %v", scenario.name, values.Comparisons, want)
		}
		if got := upstream.fetches(); got != fetches {
			t.Errorf("%s: backtest used %d extra upstream credits after shared refresh", scenario.name, got-fetches)
		}
	}
	if got := upstream.calls["statistics"]; got != 3 {
		t.Errorf("statistics fetched %d times, want 3", got)
	}
}

func refreshTestRule(t *testing.T, symbols []string, field rules.Field) rules.Rule {
	t.Helper()
	definition, err := rules.Compile(rules.Definition{
		Name: "daily price and statistics", Symbols: symbols,
		Condition: json.RawMessage(fmt.Sprintf(`{"all":[
			{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}},
			{"left":{"field":%q},"op":"gt","right":{"value":0}}
		]}`, field)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return definition
}

func refreshTestCandle(date, field string, value float64) string {
	return fmt.Sprintf(`{"values":[{"datetime":%q,%q:%g}]}`, date, field, value)
}

// refreshTestREST models short-lived cache hits for the exchange state call.
// The transport credit limiter and backoff are tested in twelvedata.
type refreshTestREST struct {
	mu    sync.Mutex
	clock time.Time
	fetch func(string, url.Values) string
	cache map[string]twelvedata.Response
	calls map[string]int
}

func (r *refreshTestREST) now() time.Time { return r.clock }

func (r *refreshTestREST) Get(_ context.Context, endpoint string, qs url.Values, ttl time.Duration) (twelvedata.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		r.cache = make(map[string]twelvedata.Response)
		r.calls = make(map[string]int)
	}
	key := endpoint + "?" + qs.Encode()
	if cached, ok := r.cache[key]; ok && r.clock.Before(cached.FetchedAt.Add(ttl)) {
		return cached, nil
	}
	response := twelvedata.Response{Body: []byte(r.fetch(endpoint, qs)), FetchedAt: r.clock}
	r.cache[key] = response
	r.calls[endpoint]++
	return response, nil
}

func (r *refreshTestREST) fetches() int {
	total := 0
	for _, count := range r.calls {
		total += count
	}
	return total
}

type refreshTestStore struct {
	mu   sync.Mutex
	data map[[32]byte]Snapshot
}

func (s *refreshTestStore) ReadSnapshot(_ context.Context, key [32]byte, now time.Time) (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot := s.data[key]
	if !now.Before(snapshot.ExpiresAt) {
		return Snapshot{}, nil
	}
	return snapshot, nil
}

func (s *refreshTestStore) WriteSnapshot(_ context.Context, key [32]byte, snapshot Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = make(map[[32]byte]Snapshot)
	}
	s.data[key] = snapshot
	return nil
}

func (s *refreshTestStore) PruneSnapshots(_ context.Context, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, snapshot := range s.data {
		if !now.Before(snapshot.ExpiresAt) {
			delete(s.data, key)
		}
	}
	return nil
}
