package twelvedata

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestWarmUsesClosedUTCProviderCandles(t *testing.T) {
	client := New("fixture")
	client.now = func() time.Time { return time.Date(2026, 12, 12, 13, 30, 25, 0, time.UTC) }
	var calls int
	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls++
		query := request.URL.Query()
		if request.URL.Path != "/time_series" || query.Get("timezone") != "UTC" ||
			query.Get("symbol") != "ABC" || query.Get("exchange") != "NYSE" || query.Get("interval") != "1min" {
			t.Fatalf("unexpected warm-up request %s", request.URL)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{
		  "values":[
		    {"datetime":"2026-12-12 13:30:00","open":"10","high":"11","low":"9","close":"10"},
		    {"datetime":"2026-12-12 13:29:00","open":"1","high":"3","low":"1","close":"2"},
		    {"datetime":"2026-12-12 13:28:00","open":"1","high":"1","low":"1","close":"1"}
		  ]
		}`))}, nil
	})
	candles, err := client.Warm(t.Context(), "ABC:NYSE", "1min", 2)
	if err != nil || calls != 1 || len(candles) != 2 || candles[0].Close != 1 || candles[1].Close != 2 || candles[1].High != 3 {
		t.Fatalf("unexpected warm-up response: %+v %v", candles, err)
	}
}
