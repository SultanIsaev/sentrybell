package daily

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
)

const (
	DefaultDays   = 30
	MaxDays       = 365
	maxIndicators = 16
	maxEndpoints  = 16
)

const (
	standardHistoryPoints = 64
	extendedHistoryPoints = 384 // Covers MaxDays and the lookback with a shared cache key.
	backtestWarmupCandles = 2
	openCandleAllowance   = 1 // Leave room for a provider row filtered as still open.
)

type Candle struct {
	Date  string
	Close float64
}

type History struct {
	Candles        []Candle
	InstrumentType string
}

type MarketData interface {
	Candles(context.Context, string, int, time.Time) (History, error)
	Indicators(context.Context, string, string, int, []rules.Indicator) (map[rules.Indicator]map[string]float64, error)
	Fundamentals(context.Context, string, string, []rules.Field) (map[rules.Field]float64, error)
}

type Backtester struct {
	data MarketData
	now  func() time.Time
}

type Alert struct {
	Symbol      string `json:"symbol"`
	TriggeredAt string `json:"triggered_at"`
	Values      any    `json:"values"`
}

func New(data MarketData) *Backtester {
	return &Backtester{data: data, now: time.Now}
}

// Run uses a snapshot of the rule. Historical observations never enter the
// live symbol owner and cannot change its checkpoint or publish an alert.
func (b *Backtester) Run(ctx context.Context, rule rules.Rule, days int) ([]Alert, error) {
	if days < 1 || days > MaxDays {
		return nil, engine.InputError(fmt.Sprintf("days must be between 1 and %d trading days", MaxDays))
	}
	if rule.News != nil || len(rule.StreamIndicators) > 0 {
		return nil, engine.InputError("daily backtests require price-only conditions, 1day indicators or fundamental fields")
	}
	for _, symbol := range rule.Symbols {
		if strings.HasPrefix(symbol, rules.EvalPrefix) {
			return nil, engine.InputError("backtest requires market symbols; EVAL: symbols have no daily provider history")
		}
	}
	specs := rule.Compiled.Indicators()
	if len(specs) > maxIndicators {
		return nil, engine.InputError(fmt.Sprintf("backtest supports at most %d distinct indicator configurations", maxIndicators))
	}
	fields := rule.Compiled.Fields()
	endpoints := make(map[string]bool)
	for _, field := range fields {
		endpoint, _, _ := strings.Cut(string(field), ".")
		endpoints[endpoint] = true
	}
	if len(endpoints) > maxEndpoints {
		return nil, engine.InputError(fmt.Sprintf("backtest supports at most %d distinct fundamental endpoints", maxEndpoints))
	}
	// Use fixed request sizes so backtests can share cached history.
	historyPoints := standardHistoryPoints
	candlesNeeded := days + backtestWarmupCandles + openCandleAllowance
	if candlesNeeded > standardHistoryPoints {
		historyPoints = extendedHistoryPoints
	}
	now := b.now()
	alerts := make([]Alert, 0)
	for _, symbol := range rule.Symbols {
		history, err := b.data.Candles(ctx, symbol, historyPoints, now)
		if err != nil {
			return nil, fmt.Errorf("%s candles: %w", symbol, err)
		}
		candles := history.Candles
		if len(candles) == 0 {
			continue
		}
		var series map[rules.Indicator]map[string]float64
		if len(specs) > 0 {
			series, err = b.data.Indicators(ctx, symbol, candles[len(candles)-1].Date, historyPoints, specs)
			if err != nil {
				return nil, fmt.Errorf("%s indicators: %w", symbol, err)
			}
		}
		var fundamentals map[rules.Field]float64
		if len(fields) > 0 {
			fundamentals, err = b.data.Fundamentals(ctx, symbol, history.InstrumentType, fields)
			if err != nil {
				return nil, fmt.Errorf("%s fundamentals: %w", symbol, err)
			}
		}
		alerts = append(alerts, evaluate(symbol, rule.Compiled, candles, series, fundamentals, days)...)
	}
	slices.SortFunc(alerts, func(a, b Alert) int {
		if order := strings.Compare(a.TriggeredAt, b.TriggeredAt); order != 0 {
			return order
		}
		return strings.Compare(a.Symbol, b.Symbol)
	})
	return alerts, nil
}

func evaluate(symbol string, condition *rules.Condition, candles []Candle, series map[rules.Indicator]map[string]float64, fields map[rules.Field]float64, days int) []Alert {
	first := max(0, len(candles)-days)
	// Two warm-up bars establish the previous operands and root truth even
	// when a branch crosses on the bar immediately before the window.
	start := max(0, first-backtestWarmupCandles)
	var previous rules.Observation
	var wasTrue bool
	var alerts []Alert
	for i, candle := range candles[start:] {
		current := rules.Observation{Price: candle.Close, Valid: true, Fields: fields}
		if len(series) > 0 {
			current.Indicators = make(map[rules.Indicator]float64, len(series))
			for spec, values := range series {
				if value, ok := values[candle.Date]; ok {
					current.Indicators[spec] = value
				}
			}
		}
		matches := condition.Match(previous, current)
		if matches && !wasTrue && start+i >= first {
			alerts = append(alerts, Alert{Symbol: symbol, TriggeredAt: candle.Date, Values: condition.Values(current)})
		}
		previous, wasTrue = current, matches
	}
	return alerts
}
