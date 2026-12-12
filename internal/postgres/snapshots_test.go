package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"os"
	"testing"
	"time"

	"sentrybell/internal/daily"
	"sentrybell/internal/twelvedata"
)

type snapshotREST func(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error)

func (f snapshotREST) Get(ctx context.Context, endpoint string, params url.Values, ttl time.Duration) (twelvedata.Response, error) {
	return f(ctx, endpoint, params, ttl)
}

func TestDailySnapshotsSurviveStoreReopenAndExpire(t *testing.T) {
	dsn := os.Getenv("SENTRYBELL_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set SENTRYBELL_TEST_DATABASE_URL to use a disposable PostgreSQL database")
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	ctx := t.Context()
	store, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if store != nil {
			store.Close()
		}
	}()

	params := url.Values{"symbol": {rand.Text()}}
	body := `{"statistics":{"market_cap":42}}`
	calls := 0
	rest := snapshotREST(func(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error) {
		calls++
		return twelvedata.Response{Body: []byte(body), FetchedAt: now}, nil
	})
	for run := range 3 {
		snapshots := daily.NewSnapshots(rest, store)
		response, err := snapshots.Get(ctx, "statistics", params, 18*time.Hour)
		if err != nil || string(response.Body) != body || !response.FetchedAt.Equal(now) {
			t.Fatalf("snapshot %d: %+v %v", run, response, err)
		}
		switch run {
		case 0:
			store.Close()
			store, err = Open(ctx, dsn)
			if err != nil {
				t.Fatal(err)
			}
		case 1:
			if calls != 1 {
				t.Fatalf("reopened store fetched again: %d calls", calls)
			}
			if err := store.PruneSnapshots(ctx, now.Add(24*time.Hour)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if calls != 2 {
		t.Fatalf("expired response was reused: %d calls", calls)
	}

	calls = 0
	rejected := snapshotREST(func(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error) {
		calls++
		if calls == 1 {
			return twelvedata.Response{}, twelvedata.RateLimitError{RetryAt: now.Add(time.Minute)}
		}
		return twelvedata.Response{}, twelvedata.ResponseError{Code: 404}
	})
	snapshots := daily.NewSnapshots(rejected, store)
	var rate twelvedata.RateLimitError
	if _, err := snapshots.Get(ctx, "earnings", params, time.Hour); !errors.As(err, &rate) {
		t.Fatalf("429 lost: %v", err)
	}
	for range 2 {
		var unavailable twelvedata.ResponseError
		if _, err := snapshots.Get(ctx, "earnings", params, time.Hour); !errors.As(err, &unavailable) || unavailable.Code != 404 {
			t.Fatalf("404 lost: %v", err)
		}
	}
	if calls != 2 {
		t.Fatalf("expected 429 to be excluded and 404 to be retained: %d calls", calls)
	}
}
