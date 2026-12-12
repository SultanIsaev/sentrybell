package news

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"testing"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/twelvedata"
)

type restFunc func(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error)

func (f restFunc) Get(ctx context.Context, endpoint string, qs url.Values, ttl time.Duration) (twelvedata.Response, error) {
	return f(ctx, endpoint, qs, ttl)
}

func TestRecentPaginatesAndUsesProviderItemIDs(t *testing.T) {
	since := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	pages := []string{
		`{"press_releases":[
			{"id":"b","datetime":"2026-12-12T12:05:00+01:00","title":"B &amp; Co.","body":"<b>excluded</b>"},
			{"id":"a","datetime":"2026-12-12T11:05:00Z","title":"Same timestamp"},
			{"id":"old","datetime":"2026-12-12T09:59:59Z","title":"Before cutoff"}
		]}`,
		`{"press_releases":[{"id":"b","datetime":"2026-12-12T11:05:00Z","title":"Duplicate on page two"}]}`,
	}
	var calls int
	source := NewProvider(restFunc(func(_ context.Context, endpoint string, query url.Values, _ time.Duration) (twelvedata.Response, error) {
		calls++
		if endpoint != "press_releases" || query.Get("symbol") != "ABC" || query.Get("exchange") != "NYSE" ||
			query.Get("start_date") != "2026-12-12T10:00:00" || query.Get("timezone") != "UTC" ||
			query.Get("page") != strconv.Itoa(calls) || query.Get("outputsize") != "3" {
			t.Fatalf("unexpected page request: %s %v", endpoint, query)
		}
		return twelvedata.Response{Body: []byte(pages[calls-1])}, nil
	}))
	items, err := source.Recent(t.Context(), engine.NewsTarget{Symbol: "ABC:NYSE", Since: since})
	if err != nil || calls != 2 || len(items) != 2 || items[0].ID != "a" || items[1].ID != "b" ||
		!items[0].PublishedAt.Equal(items[1].PublishedAt) || items[1].Title != "B & Co." {
		t.Fatalf("calls=%d items=%+v err=%v", calls, items, err)
	}
}

func TestRecentReturnsItemsFromSuccessfulPagesWhenNextPageIsRateLimited(t *testing.T) {
	failure := twelvedata.RateLimitError{RetryAt: time.Unix(1_797_000_000, 0).UTC()}
	source := NewProvider(restFunc(func(_ context.Context, _ string, query url.Values, _ time.Duration) (twelvedata.Response, error) {
		if query.Get("page") == "2" {
			return twelvedata.Response{}, failure
		}
		return twelvedata.Response{Body: []byte(`{"press_releases":[
			{"id":"a","datetime":"2026-12-12T11:01:00","title":"A"},
			{"id":"b","datetime":"2026-12-12T11:02:00Z","title":"B"},
			{"id":"c","datetime":"2026-12-12T11:03:00Z","title":"C"}]}`)}, nil
	}))
	items, err := source.Recent(t.Context(), engine.NewsTarget{Symbol: "ABC", Since: time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)})
	if !errors.Is(err, failure) || len(items) != 3 || items[0].PublishedAt.Format(time.RFC3339) != "2026-12-12T11:01:00Z" {
		t.Fatalf("items=%+v err=%v", items, err)
	}
}
