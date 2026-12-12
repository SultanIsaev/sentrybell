package engine

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"sentrybell/internal/price"
	"sentrybell/internal/rules"
)

func TestCrossingIndexMatchesReferenceWithTiesAndRemoval(t *testing.T) {
	var matcher symbolMatcher
	rng := rand.New(rand.NewPCG(5234, 451))
	type candidate struct {
		id        string
		threshold float64
		start     int64
		above     bool
	}
	var candidates []candidate
	for i := range 512 {
		level := float64(rng.IntN(81)-40) / 4
		if i%13 == 0 {
			level += 0.000000001
		}
		c := candidate{fmt.Sprintf("%05d", i), level, int64(rng.IntN(7)), i%2 == 0}
		candidates = append(candidates, c)
		entry := indexedCrossing{threshold: price.FromFloat(c.threshold), rule: &rules.Rule{ID: c.id}, firstTick: c.start}
		index := &matcher.below
		if c.above {
			index = &matcher.above
		}
		*index = insertCrossing(*index, entry)
		if i%5 == 0 {
			*index = removeCrossing(*index, entry)
			candidates = candidates[:len(candidates)-1]
		}
	}
	for i := range 200 {
		from, to := float64(rng.IntN(83)-41)/4, float64(rng.IntN(83)-41)/4
		seq := int64(i % 10)
		var got, want []string
		matcher.crossings(price.FromFloat(from), price.FromFloat(to), seq, func(rule *rules.Rule) bool {
			got = append(got, rule.ID)
			return true
		})
		for _, c := range candidates {
			if seq >= c.start && ((c.above && from <= c.threshold && to > c.threshold) ||
				(!c.above && from >= c.threshold && to < c.threshold)) {
				want = append(want, c.id)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("crossing %g -> %g at %d: got %v, want %v", from, to, seq, got, want)
		}
	}
}

func TestIndexedCrossingRequiresItsOwnBaselineAfterRestart(t *testing.T) {
	e, repo := newTestEngine(t)
	if err := e.ApplyEval(t.Context(), []Tick{observe("EVAL:X", 9, 100)}); err != nil {
		t.Fatal(err)
	}
	id := addTestRule(t, e, `{"left":{"value":10},"op":"crosses_below","right":{"price":{}}}`, "EVAL:X")
	restarted, err := New(t.Context(), repo, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restarted.Close)
	if err := restarted.ApplyEval(t.Context(), []Tick{observe("EVAL:X", 11, 200)}); err != nil || len(repo.alerts) != 0 {
		t.Fatalf("crossed without an observation of its own: %+v, %v", repo.alerts, err)
	}
	if err := restarted.ApplyEval(t.Context(), []Tick{observe("EVAL:X", 10, 300), observe("EVAL:X", 11, 300)}); err != nil ||
		len(repo.alerts) != 1 || repo.alerts[0].RuleID != id {
		t.Fatalf("rearmed equality crossing: %+v, %v", repo.alerts, err)
	}
}
