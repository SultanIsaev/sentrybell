package engine

import (
	"errors"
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

func TestIndexedComparisonsMatchReferenceAtEqualityAndAfterRestart(t *testing.T) {
	e, repo := newTestEngine(t)
	const symbol = "EVAL:STATIC"
	if err := e.ApplyEval(t.Context(), []Tick{observe(symbol, 11, 100)}); err != nil {
		t.Fatal(err)
	}
	values := []float64{11, 11, 10, 9.999999999, 10, 10.000000001, 12, 9, 10, 11}
	want := make(map[string][]int64)
	for _, op := range []string{"gt", "gte", "lt", "lte"} {
		for _, reversed := range []bool{false, true} {
			left, right := `{"price":{}}`, `{"value":10}`
			if reversed {
				left, right = right, left
			}
			id := addTestRule(t, e, fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, left, op, right), symbol)
			condition := repo.rules[id].Compiled
			wasTrue := false
			for i, value := range values {
				next := condition.Match(rules.Observation{}, rules.Observation{Price: value, Valid: true})
				if next && !wasTrue {
					want[id] = append(want[id], int64(i+2))
				}
				wasTrue = next
			}
		}
	}
	var ticks []Tick
	for i, value := range values {
		ticks = append(ticks, observe(symbol, value, 101+i))
	}
	if err := e.ApplyEval(t.Context(), ticks[:5]); err != nil {
		t.Fatal(err)
	}
	e.Close()
	// Emulate older stored rules with checkpoints but no activation metadata.
	for id, rule := range repo.rules {
		rule.CrossingStart = nil
		repo.rules[id] = rule
	}
	restarted, err := New(t.Context(), repo, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restarted.Close)
	if err := restarted.ApplyEval(t.Context(), ticks[5:]); err != nil {
		t.Fatal(err)
	}
	got := make(map[string][]int64)
	for _, alert := range repo.alerts {
		got[alert.RuleID] = append(got[alert.RuleID], alert.Sequence)
	}
	for id, expected := range want {
		if !slices.Equal(got[id], expected) {
			t.Errorf("rule %s fired at %v, want %v", id, got[id], expected)
		}
	}
}

func TestIndexedComparisonRetainsCommittedTruthAndFirstTickOnRollback(t *testing.T) {
	e, repo := newTestEngine(t)
	const symbol = "EVAL:ROLLBACK"
	const condition = `{"left":{"price":{}},"op":"gte","right":{"value":10}}`
	first := addTestRule(t, e, condition, symbol)
	if err := e.ApplyEval(t.Context(), []Tick{observe(symbol, 10, 100)}); err != nil {
		t.Fatal(err)
	}
	second := addTestRule(t, e, condition, symbol)
	rollback := errors.New("known rollback")
	repo.fail = rollback
	batch := []Tick{observe(symbol, 9, 200), observe(symbol, 10, 300)}
	if err := e.ApplyEval(t.Context(), batch); !errors.Is(err, rollback) {
		t.Fatalf("unexpected error: %v", err)
	}
	checkpoint := repo.states[symbol]
	if checkpoint.Sequence != 1 || !checkpoint.Matches[first] || checkpoint.Matches[second] || len(repo.alerts) != 1 {
		t.Fatalf("rollback changed the committed state: %+v, %+v", checkpoint, repo.alerts)
	}
	repo.fail = nil
	if err := e.ApplyEval(t.Context(), []Tick{observe(symbol, 10, 400)}); err != nil ||
		len(repo.alerts) != 2 || repo.alerts[1].RuleID != second || repo.alerts[1].Sequence != 2 {
		t.Fatalf("the pending rule must fire at its first committed observation: %+v, %v", repo.alerts, err)
	}
}
