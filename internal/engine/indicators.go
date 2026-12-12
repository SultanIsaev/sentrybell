package engine

import (
	"context"
	"fmt"
	"strings"

	"sentrybell/internal/indicator"
	"sentrybell/internal/rules"
)

const (
	maxIndicatorSymbols = 256
	maxSymbolIndicators = 32
)

type Warmup interface {
	Warm(context.Context, string, string, int) ([]indicator.Candle, error)
}

type seriesConfigs map[string]map[string]indicator.Config
type warmHistory map[string]map[string][]indicator.Candle

// Request closed provider bars before acquiring the catalog gate. Staging
// and committing them remains the responsibility of the shard owner.
func (e *Engine) warmRule(ctx context.Context, rule rules.Rule) (warmHistory, error) {
	if len(rule.StreamIndicators) == 0 {
		return nil, nil
	}
	counts := make(map[string]int)
	for _, spec := range rule.StreamIndicators {
		// Include a few extra closed bars because source tick time may lag
		// the provider's REST publication clock at subscription startup.
		count := min(indicator.MaxHistory, spec.Config.WarmBars()+8)
		counts[spec.Interval] = max(counts[spec.Interval], count)
	}
	history := make(warmHistory)
	for _, symbol := range rule.Symbols {
		if strings.HasPrefix(symbol, rules.EvalPrefix) {
			continue
		}
		if e.warmup == nil {
			return nil, ErrUnavailable
		}
		history[symbol] = make(map[string][]indicator.Candle)
		for interval, count := range counts {
			candles, err := e.warmup.Warm(ctx, symbol, interval, count)
			if err != nil {
				return nil, fmt.Errorf("warm up %s %s: %w", symbol, interval, err)
			}
			history[symbol][interval] = candles
		}
	}
	return history, nil
}

func (e *Engine) prepareIndicatorRule(rule rules.Rule, warm warmHistory) (map[string]*SymbolState, error) {
	if len(rule.StreamIndicators) == 0 {
		return nil, nil
	}
	changes := make(map[string]*SymbolState)
	added, evalAdded := 0, 0
	for _, symbol := range rule.Symbols {
		old := e.stateForSymbol(symbol)
		matcher := e.matchersForSymbol(symbol)[symbol]
		if matcher == nil || len(matcher.indicators) == 0 {
			added++
		}
		if old == nil && strings.HasPrefix(symbol, rules.EvalPrefix) {
			evalAdded++
		}
		configs := make(seriesConfigs)
		for _, existing := range e.bySymbol[symbol] {
			configs.include(existing.StreamIndicators)
		}
		configs.include(rule.StreamIndicators)
		if configs.count() > maxSymbolIndicators {
			return nil, InputError(fmt.Sprintf("%s supports at most %d stream indicator configurations", symbol, maxSymbolIndicators))
		}
		next := beginState(old)
		next.configureIndicators(configs, warm[symbol])
		changes[symbol] = next
	}
	if e.indicatorSymbols+added > maxIndicatorSymbols || e.evalSymbols+evalAdded > maxEvalSymbols {
		return nil, ErrCapacity
	}
	return changes, nil
}

func (configs seriesConfigs) include(specs []rules.Indicator) {
	for _, spec := range specs {
		if configs[spec.Interval] == nil {
			configs[spec.Interval] = make(map[string]indicator.Config)
		}
		configs[spec.Interval][spec.Key] = spec.Config
	}
}

func (configs seriesConfigs) count() int {
	var total int
	for _, interval := range configs {
		total += len(interval)
	}
	return total
}

func (state *SymbolState) configureIndicators(configs seriesConfigs, warm map[string][]indicator.Candle) {
	for interval := range state.Indicators {
		if _, active := configs[interval]; !active {
			delete(state.Indicators, interval)
		}
	}
	if len(configs) == 0 {
		state.Indicators = nil
		return
	}
	if state.Indicators == nil {
		state.Indicators = make(map[string]*indicator.Track)
	}
	for interval, specs := range configs {
		track := state.Indicators[interval]
		if track == nil {
			track = &indicator.Track{}
			state.Indicators[interval] = track
		}
		track.Configure(specs, warm[interval], indicator.Duration(interval))
	}
}

func (m *symbolMatcher) indicatorValues(state *SymbolState) map[rules.Indicator]float64 {
	var values map[rules.Indicator]float64
	for spec := range m.indicators {
		track := state.Indicators[spec.Interval]
		if track == nil || track.Series[spec.Key] == nil {
			continue
		}
		if value, ok := track.Series[spec.Key].Output(spec.Field); ok {
			if values == nil {
				values = make(map[rules.Indicator]float64, len(m.indicators))
			}
			values[spec] = value
		}
	}
	return values
}
