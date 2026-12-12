package engine

import (
	"encoding/json"
	"maps"
	"strconv"
	"strings"
	"time"

	"sentrybell/internal/indicator"
	"sentrybell/internal/price"
	"sentrybell/internal/rules"
)

func beginState(previous *SymbolState) *SymbolState {
	if previous == nil {
		return &SymbolState{}
	}
	copy := *previous
	// The committed map remains immutable. A staged batch clones it only
	// when a rule's truth actually changes.
	copy.matchesShared = previous.Matches != nil
	if len(previous.Indicators) > 0 {
		copy.Indicators = make(map[string]*indicator.Track, len(previous.Indicators))
		for interval, track := range previous.Indicators {
			copy.Indicators[interval] = track.Clone()
		}
	}
	return &copy
}

func (s *SymbolState) writableMatches() {
	if s.matchesShared {
		s.Matches = maps.Clone(s.Matches)
		s.matchesShared = false
	}
	if s.Matches == nil {
		s.Matches = make(map[string]bool)
	}
}

func (s *SymbolState) setMatch(id string, matches bool) {
	if previous, seen := s.Matches[id]; seen && previous == matches {
		return
	}
	s.writableMatches()
	s.Matches[id] = matches
}

func (s *SymbolState) removeMatch(id string) {
	if _, exists := s.Matches[id]; exists {
		s.writableMatches()
		delete(s.Matches, id)
	}
}

func makeAlertID(rule, symbol string, sequence int64) string {
	var digits [20]byte
	number := strconv.AppendInt(digits[:0], sequence, 10)
	var id strings.Builder
	id.Grow(len(rule) + len(symbol) + len(number) + 2)
	id.WriteString(rule)
	id.WriteByte('/')
	id.WriteString(symbol)
	id.WriteByte('/')
	_, _ = id.Write(number)
	return id.String()
}

func matchTick(state *SymbolState, matcher *symbolMatcher, tick Tick, alerts []Alert, now func() time.Time) ([]Alert, error) {
	previousSequence := state.Sequence
	state.Sequence++
	incoming := price.FromFloat(tick.Price)
	if matcher == nil {
		state.previous = incoming
		state.LastTick, state.LastPrice = tick.Time.UTC(), tick.Price
		return alerts, nil
	}
	current := rules.Observation{Price: tick.Price, Valid: true}
	var previousIndicators map[rules.Indicator]float64
	if len(state.Indicators) > 0 {
		previousIndicators = matcher.indicatorValues(state)
		current.Indicators = previousIndicators
		advanced := false
		for interval, track := range state.Indicators {
			if track.Advance(tick.Time, indicator.Duration(interval), tick.Price) {
				advanced = true
			}
		}
		if advanced {
			current.Indicators = matcher.indicatorValues(state)
		}
	}
	var failed error
	fire := func(rule *rules.Rule) bool {
		if len(alerts) >= maxBatchAlerts {
			failed = ErrCapacity
			return false
		}
		values, err := json.Marshal(rule.Compiled.Values(current))
		if err != nil {
			failed = err
			return false
		}
		alerts = append(alerts, Alert{
			ID:     makeAlertID(rule.ID, tick.Symbol, state.Sequence),
			RuleID: rule.ID, User: rule.User, Symbol: tick.Symbol, Sequence: state.Sequence,
			TriggeredAt: tick.Time.UTC(), DetectedAt: now().UTC().Truncate(time.Microsecond), Values: values,
			ReceivedAt: tick.ReceivedAt,
		})
		return true
	}

	if matcher.above != nil || matcher.below != nil {
		if !matcher.crossings(state.previous, incoming, previousSequence, fire) {
			return nil, failed
		}
	}
	if matcher.lowerClosed != nil || matcher.upperClosed != nil {
		if !matcher.staticTransitions(state, current, incoming, fire) {
			return nil, failed
		}
	}
	for _, rule := range matcher.generic {
		matched, seen := state.Matches[rule.ID]
		previous := rules.Observation{Price: state.LastPrice, Valid: seen, Indicators: previousIndicators}
		next := rule.Compiled.Match(previous, current)
		state.setMatch(rule.ID, next)
		if !matched && next && !fire(rule) {
			return nil, failed
		}
	}
	state.previous = incoming
	state.LastTick, state.LastPrice = tick.Time.UTC(), tick.Price
	return alerts, nil
}
