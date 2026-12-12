package indicator

import (
	"maps"
	"slices"
	"time"
)

const recentCandles = 256

type Candle struct {
	Start time.Time `json:"t"`
	Open  float64   `json:"o"`
	High  float64   `json:"h"`
	Low   float64   `json:"l"`
	Close float64   `json:"c"`
}

func (c Candle) sample(series string) float64 {
	switch series {
	case "open":
		return c.Open
	case "high":
		return c.High
	case "low":
		return c.Low
	default:
		return c.Close
	}
}

type Track struct {
	Current *Candle                `json:"current,omitempty"`
	History []Candle               `json:"history,omitempty"`
	Seed    []Candle               `json:"seed,omitempty"`
	Series  map[string]*Calculator `json:"series"`
}

func (t *Track) Clone() *Track {
	next := &Track{
		History: slices.Clone(t.History),
		// Seed is immutable until an owned track consumes it.
		Seed:   t.Seed,
		Series: make(map[string]*Calculator, len(t.Series)),
	}
	if t.Current != nil {
		current := *t.Current
		next.Current = &current
	}
	for key, series := range t.Series {
		next.Series[key] = series.Clone()
	}
	return next
}

// Configure reuses existing accumulators. New configurations share closed
// history, preferring candles built from ticks over overlapping REST candles.
func (t *Track) Configure(configs map[string]Config, warm []Candle, step time.Duration) {
	maps.DeleteFunc(t.Series, func(key string, _ *Calculator) bool {
		_, needed := configs[key]
		return !needed
	})
	if t.Series == nil {
		t.Series = make(map[string]*Calculator, len(configs))
	}
	if t.Current == nil {
		if len(warm) > 0 {
			t.Seed = Merge(t.Seed, warm)
		}
	} else if len(warm) > 0 {
		warm = Merge(warm, t.History)
	}
	for key, config := range configs {
		if t.Series[key] != nil {
			continue
		}
		series := &Calculator{Config: config}
		if t.Current != nil {
			history := warm
			if len(history) == 0 {
				history = t.History
			}
			for _, candle := range history {
				if candle.Start.Add(step).After(t.Current.Start) {
					break
				}
				series.Update(candle)
			}
		}
		t.Series[key] = series
	}
}

func (t *Track) Advance(at time.Time, step time.Duration, price float64) bool {
	start := at.UTC().Truncate(step)
	if t.Current == nil {
		for _, candle := range t.Seed {
			if candle.Start.Add(step).After(start) {
				break
			}
			t.close(candle)
		}
		t.Seed = nil
	} else if !start.After(t.Current.Start) {
		t.Current.High = max(t.Current.High, price)
		t.Current.Low = min(t.Current.Low, price)
		t.Current.Close = price
		return false
	} else {
		t.close(*t.Current)
	}
	t.Current = &Candle{Start: start, Open: price, High: price, Low: price, Close: price}
	return true
}

func (t *Track) close(candle Candle) {
	for _, series := range t.Series {
		series.Update(candle)
	}
	if len(t.History) < recentCandles {
		t.History = append(t.History, candle)
	} else {
		copy(t.History, t.History[1:])
		t.History[len(t.History)-1] = candle
	}
}

// Merge returns a chronological, bounded series with the second input winning
// overlap. Input arrays are immutable snapshots.
func Merge(earlier, preferred []Candle) []Candle {
	byStart := make(map[int64]Candle, len(earlier)+len(preferred))
	for _, candles := range [][]Candle{earlier, preferred} {
		for _, candle := range candles {
			byStart[candle.Start.Unix()] = candle
		}
	}
	result := slices.Collect(maps.Values(byStart))
	slices.SortFunc(result, func(a, b Candle) int { return a.Start.Compare(b.Start) })
	return result[max(0, len(result)-MaxHistory):]
}
