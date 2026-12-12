package indicator

import (
	"encoding/json"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The reference file contains Twelve Data time_series rows and indicator
// responses for the same symbol, interval and cutoff. Run with
// SENTRYBELL_INDICATOR_REFERENCE set to a captured JSON file.
func TestTwelveDataReference(t *testing.T) {
	path := os.Getenv("SENTRYBELL_INDICATOR_REFERENCE")
	if path == "" {
		t.Skip("set SENTRYBELL_INDICATOR_REFERENCE to a Twelve Data reference capture")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var windows map[string]map[string][]map[string]string
	if err := json.Unmarshal(data, &windows); err != nil {
		t.Fatal(err)
	}
	for _, interval := range []string{"1min", "5min", "1h"} {
		window := windows[interval]
		if len(window["time_series"]) == 0 {
			t.Fatalf("no matching candles for %s", interval)
		}
		candles := slices.Clone(window["time_series"])
		slices.SortFunc(candles, func(a, b map[string]string) int { return strings.Compare(a["datetime"], b["datetime"]) })
		for _, name := range []string{"sma", "ema", "rsi", "macd", "bbands", "roc"} {
			t.Run(interval+"/"+name, func(t *testing.T) {
				config, _, err := Parse(name, "", "{}")
				if err != nil {
					t.Fatal(err)
				}
				calculator := Calculator{Config: config}
				oracle := make(map[string]map[string]string)
				for _, row := range window[name] {
					oracle[row["datetime"]] = row
				}
				compared := 0
				maxError := float64(0)
				for _, candle := range candles {
					close, err := strconv.ParseFloat(candle["close"], 64)
					if err != nil {
						t.Fatal(err)
					}
					calculator.Update(Candle{Close: close})
					for field, text := range oracle[candle["datetime"]] {
						if field == "datetime" {
							continue
						}
						want, err := strconv.ParseFloat(text, 64)
						if err != nil {
							t.Fatal(err)
						}
						got, ok := calculator.Output(field)
						if !ok {
							t.Fatalf("%s %s was not ready", candle["datetime"], field)
						}
						relative := math.Abs(want-got) / max(math.Abs(want), 1e-8)
						maxError = max(maxError, relative)
						if relative > 0.005 {
							t.Errorf("%s %s got %.12g want %.12g (%.4f%%)", candle["datetime"], field, got, want, 100*relative)
						}
						compared++
					}
				}
				if compared == 0 {
					t.Fatal("no reference dates overlapped the candle series")
				}
				t.Logf("%d points, max relative error %.6f%%", compared, 100*maxError)
			})
		}
	}
}
