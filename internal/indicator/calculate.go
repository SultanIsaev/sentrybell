package indicator

import (
	"math"
	"slices"
)

type Calculator struct {
	Config      Config
	Value       float64
	Ready       bool
	Deviation   float64
	Rolling     Rolling
	Fast        EMA
	Slow        EMA
	Signal      EMA
	Previous    float64
	HasPrevious bool
	Changes     int
	Gain        float64
	Loss        float64
}

type Rolling struct {
	Values []float64
	Next   int
	Mean   float64
	M2     float64
}

type EMA struct {
	Value   float64
	Samples int
}

func (s *Calculator) Clone() *Calculator {
	next := *s
	next.Rolling.Values = slices.Clone(s.Rolling.Values)
	return &next
}

func (e *EMA) update(value float64, period int) bool {
	if e.Samples < period {
		e.Samples++
		e.Value += (value - e.Value) / float64(e.Samples)
	} else {
		e.Value += (value - e.Value) * (2 / float64(period+1))
	}
	return e.Samples == period
}

// update replaces the oldest sample and adjusts the central moment in
// constant time. The central moment avoids cancellation in sum(x*x)-sum(x)^2.
func (w *Rolling) update(value float64, period int) (dropped float64, full bool) {
	n := len(w.Values)
	if n == period {
		old := w.Values[w.Next]
		w.Values[w.Next] = value
		w.Next = (w.Next + 1) % period
		if period == 1 {
			w.Mean, w.M2 = value, 0
		} else {
			delta := value - old
			pre := w.Mean
			w.Mean += delta / float64(period)
			w.M2 = max(0, w.M2+delta*((value-w.Mean)+(old-pre)))
		}
		return old, true
	}

	w.Values = append(w.Values, value)
	delta := value - w.Mean
	w.Mean += delta / float64(n+1)
	w.M2 += delta * (value - w.Mean)
	return 0, false
}

func (s *Calculator) Update(candle Candle) {
	close := candle.sample(s.Config.Series)
	period := s.Config.Period
	switch s.Config.Name {
	case "sma", "bbands":
		s.Rolling.update(close, period)
		s.Ready = len(s.Rolling.Values) == period
		s.Value = s.Rolling.Mean
		if s.Ready && s.Config.Name == "bbands" {
			s.Deviation = s.Config.Deviation * math.Sqrt(s.Rolling.M2/float64(period))
		}
	case "roc":
		start, full := s.Rolling.update(close, period)
		s.Ready = full && start != 0
		if s.Ready {
			s.Value = 100 * (close - start) / start
		}
	case "ema":
		s.Ready = s.Fast.update(close, period)
		s.Value = s.Fast.Value
	case "rsi":
		s.updateRSI(close, period)
	case "macd":
		s.Fast.update(close, s.Config.Fast)
		s.Ready = s.Slow.update(close, s.Config.Slow)
		if s.Ready {
			s.Value = s.Fast.Value - s.Slow.Value
			s.Signal.update(s.Value, s.Config.Signal)
		}
	}
}

func (s *Calculator) updateRSI(close float64, period int) {
	if !s.HasPrevious {
		s.Previous, s.HasPrevious = close, true
		return
	}
	diff := close - s.Previous
	s.Previous = close
	gain, loss := max(diff, 0), max(-diff, 0)
	if s.Changes < period {
		s.Changes++
		s.Gain += (gain - s.Gain) / float64(s.Changes)
		s.Loss += (loss - s.Loss) / float64(s.Changes)
	} else {
		s.Gain += (gain - s.Gain) / float64(period)
		s.Loss += (loss - s.Loss) / float64(period)
	}
	s.Ready = s.Changes == period
	if s.Gain+s.Loss == 0 {
		s.Value = 0
	} else {
		s.Value = 100 * s.Gain / (s.Gain + s.Loss)
	}
}

func (s *Calculator) Output(field string) (float64, bool) {
	if !s.Ready {
		return 0, false
	}
	result := s.Value
	switch field {
	case "macd_signal", "macd_hist":
		if s.Signal.Samples < s.Config.Signal {
			return 0, false
		}
		if field == "macd_signal" {
			result = s.Signal.Value
		} else {
			result = s.Value - s.Signal.Value
		}
	case "upper_band":
		result += s.Deviation
	case "lower_band":
		result -= s.Deviation
	}
	return result, !math.IsNaN(result) && !math.IsInf(result, 0)
}
