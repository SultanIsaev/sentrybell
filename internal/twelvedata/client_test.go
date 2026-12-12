package twelvedata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestMarketDataSharesResponses(t *testing.T) {
	client := New("test-key")
	var calls atomic.Int32
	client.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "apikey test-key" || r.URL.Query().Get("symbol") != "EUR/USD" {
			t.Error("provider request did not encode the header and symbol")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok","values":[]}`))}, nil
	})
	var workers sync.WaitGroup
	begin := make(chan struct{})
	for range 16 {
		workers.Go(func() {
			<-begin
			if _, err := client.Get(t.Context(), "time_series", url.Values{"symbol": {"EUR/USD"}}, time.Minute); err != nil {
				t.Error(err)
			}
		})
	}
	close(begin)
	workers.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("provider got %d calls for one request key", got)
	}
	stats := client.Stats()
	if stats.Charged != 1 || stats.CacheHits+stats.Shared != 15 {
		t.Fatalf("unexpected sharing counters: %+v", stats)
	}
}

func TestRateLimitBlocksAllEndpointsUntilNextMinute(t *testing.T) {
	client := New("test-key")
	now := time.Date(2026, 12, 12, 11, 12, 57, 0, time.UTC)
	client.now = func() time.Time { return now }
	var calls int
	client.http.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		body := `{"status":"ok"}`
		if calls == 1 {
			body = `{"status":"error","code":429}`
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})

	var rate RateLimitError
	for _, request := range []struct {
		context  context.Context
		endpoint string
	}{
		{Background(t.Context()), "sma"},
		{t.Context(), "rsi"},
		{Background(t.Context()), "statistics"},
	} {
		if _, err := client.Get(request.context, request.endpoint, nil, time.Minute); !errors.As(err, &rate) || !rate.RetryAt.Equal(now.Add(3*time.Second)) {
			t.Fatalf("%s returned %v", request.endpoint, err)
		}
	}
	if calls != 1 {
		t.Fatalf("blocked client called upstream: %d", calls)
	}
	if stats := client.Stats(); stats.Provider429 != 1 || stats.Charged != 1 || stats.Deferred != 2 || !stats.BlockedUntil.Equal(rate.RetryAt) {
		t.Fatalf("unexpected rate limit counters: %+v", stats)
	}
	now = now.Add(3 * time.Second)
	if _, err := client.Get(t.Context(), "rsi", nil, time.Minute); err != nil || calls != 2 {
		t.Fatalf("minute rollover: calls=%d err=%v", calls, err)
	}
	if stats := client.Stats(); stats.Used != 1 || stats.BackgroundUsed != 0 || !stats.BlockedUntil.IsZero() {
		t.Fatalf("unexpected counters after minute rollover: %+v", stats)
	}
}

func TestBackgroundBudgetLeavesInteractiveCredits(t *testing.T) {
	client := New("test-key")
	now := time.Date(2026, 12, 12, 11, 12, 0, 0, time.UTC)
	client.now = func() time.Time { return now }
	var calls int
	client.http.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})
	for minute := range 4 {
		background := Background(t.Context())
		for i := range backgroundMinuteCredits {
			params := url.Values{"symbol": {fmt.Sprintf("MARKET-%d-%d", minute, i)}}
			if _, err := client.Get(background, "time_series", params, time.Minute); err != nil {
				t.Fatalf("background request %d of minute %d: %v", i, minute, err)
			}
		}
		var rate RateLimitError
		if _, err := client.Get(background, "earnings", nil, 0); !errors.As(err, &rate) || !rate.RetryAt.Equal(now.Add(time.Minute)) {
			t.Fatalf("background budget exceeded, err=%v", err)
		}
		for i := range minuteCredits - backgroundMinuteCredits {
			params := url.Values{"symbol": {fmt.Sprintf("USER-%d-%d", minute, i)}}
			if _, err := client.Get(t.Context(), "statistics", params, 0); err != nil {
				t.Fatalf("interactive request %d of minute %d: %v", i, minute, err)
			}
		}
		if _, err := client.Get(t.Context(), "earnings", nil, 0); !errors.As(err, &rate) || !rate.RetryAt.Equal(now.Add(time.Minute)) {
			t.Fatalf("total budget exceeded, err=%v", err)
		}
		cached := url.Values{"symbol": {fmt.Sprintf("MARKET-%d-%d", minute, backgroundMinuteCredits-1)}}
		if _, err := client.Get(background, "time_series", cached, time.Minute); err != nil {
			t.Fatalf("cached request during budget pause: %v", err)
		}
		stats := client.Stats()
		if stats.Used != minuteCredits || stats.BackgroundUsed != backgroundMinuteCredits || stats.Charged != uint64(calls) {
			t.Fatalf("unexpected budget counters: %+v, calls=%d", stats, calls)
		}
		now = now.Add(time.Minute)
	}
	if stats := client.Stats(); calls != 4*minuteCredits || stats.Used != 0 || stats.CacheHits != 4 || stats.Deferred != 8 {
		t.Fatalf("unexpected counters after %d calls: %+v", calls, stats)
	}
}

func TestBackgroundLeavesInteractiveConnections(t *testing.T) {
	client := New("test-key")
	started := make(chan struct{})
	release := make(chan struct{})
	client.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		select {
		case started <- struct{}{}:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		<-release
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var requests sync.WaitGroup
	defer func() {
		close(release)
		requests.Wait()
	}()
	start := func(ctx context.Context, i int) {
		t.Helper()
		requests.Go(func() {
			params := url.Values{"symbol": {fmt.Sprint(i)}}
			if _, err := client.Get(ctx, "time_series", params, 0); err != nil {
				t.Error(err)
			}
		})
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("request did not reach provider")
		}
	}
	background := Background(ctx)
	for i := range maxBackgroundConcurrent {
		start(background, i)
	}
	if _, err := client.Get(background, "statistics", nil, 0); !errors.Is(err, ErrBusy) {
		t.Fatalf("background request used an interactive slot: %v", err)
	}
	for i := maxBackgroundConcurrent; i < maxConcurrent; i++ {
		start(ctx, i)
	}
	if _, err := client.Get(ctx, "statistics", nil, 0); !errors.Is(err, ErrBusy) {
		t.Fatalf("request exceeded the concurrent provider limit: %v", err)
	}
}

func TestCacheTTLFromRequestStart(t *testing.T) {
	client := New("test-key")
	now := time.Date(2026, 12, 12, 11, 12, 0, 0, time.UTC)
	initial := now
	client.now = func() time.Time { return now }
	var calls int
	client.http.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		now = now.Add(40 * time.Second)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})
	response, err := client.Get(t.Context(), "time_series", nil, time.Minute)
	if err != nil || !response.FetchedAt.Equal(initial) {
		t.Fatalf("first response: %+v, err=%v", response, err)
	}
	if _, err := client.Get(t.Context(), "time_series", nil, time.Minute); err != nil || calls != 1 {
		t.Fatalf("fresh cache: calls=%d, err=%v", calls, err)
	}
	now = now.Add(20 * time.Second)
	if _, err := client.Get(t.Context(), "time_series", nil, time.Minute); err != nil || calls != 2 {
		t.Fatalf("expired cache: calls=%d, err=%v", calls, err)
	}
	if _, err := client.Get(t.Context(), "time_series", nil, 0); err != nil || calls != 3 {
		t.Fatalf("cache bypass: calls=%d, err=%v", calls, err)
	}
}

func TestMarketStateNegativeCacheExpires(t *testing.T) {
	client := New("test-key")
	now := time.Date(2026, 12, 12, 11, 12, 0, 0, time.UTC)
	client.now = func() time.Time { return now }
	var calls int
	client.http.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	request := func(endpoint string, wantCalls int) {
		t.Helper()
		var rejected ResponseError
		_, err := client.Get(t.Context(), endpoint, nil, time.Hour)
		if !errors.As(err, &rejected) || rejected.Code != http.StatusForbidden || calls != wantCalls {
			t.Fatalf("%s: calls=%d, err=%v", endpoint, calls, err)
		}
	}
	request("market_state", 1)
	request("market_state", 1)
	now = now.Add(negativeMarketStateTTL)
	request("market_state", 2)
	request("statistics", 3)
	request("statistics", 4)
}
