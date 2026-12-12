package twelvedata

import (
	"errors"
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
	for _, endpoint := range []string{"sma", "rsi"} {
		if _, err := client.Get(t.Context(), endpoint, nil, time.Minute); !errors.As(err, &rate) || !rate.RetryAt.Equal(now.Add(3*time.Second)) {
			t.Fatalf("%s returned %v", endpoint, err)
		}
	}
	if calls != 1 {
		t.Fatalf("blocked client called upstream: %d", calls)
	}
	now = now.Add(3 * time.Second)
	if _, err := client.Get(t.Context(), "rsi", nil, time.Minute); err != nil || calls != 2 {
		t.Fatalf("minute rollover: calls=%d err=%v", calls, err)
	}
}
