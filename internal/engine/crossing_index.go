package engine

import (
	"slices"
	"strings"

	"sentrybell/internal/price"
	"sentrybell/internal/rules"
)

type symbolMatcher struct {
	generic     []*rules.Rule
	indicators  map[rules.Indicator]int
	above       *crossingNode
	below       *crossingNode
	lowerClosed *crossingNode
	upperClosed *crossingNode
	pending     map[int64][]indexedCrossing
}

type indexedCrossing struct {
	threshold  price.Value
	rule       *rules.Rule
	firstTick  int64
	upwardTrue bool
}

func (m *symbolMatcher) add(symbol string, rule *rules.Rule, state *SymbolState) {
	if len(rule.StreamIndicators) > 0 {
		if m.indicators == nil {
			m.indicators = make(map[rules.Indicator]int)
		}
		for _, spec := range rule.StreamIndicators {
			m.indicators[spec]++
		}
	}
	threshold, ok := rule.Compiled.PriceThreshold()
	firstTick, hasStart := rule.CrossingStart[symbol]
	if !ok || (threshold.Crossing && !hasStart) {
		m.generic = append(m.generic, rule)
		return
	}
	var committedSequence int64
	if state != nil {
		committedSequence = state.Sequence
	}
	if !hasStart {
		// Older plain comparisons already checkpoint their truth. A missing
		// result can safely take the first-observation path: an unobserved
		// comparison and a previously false one both fire if true now.
		firstTick = committedSequence + 1
		if state != nil {
			if _, seen := state.Matches[rule.ID]; seen {
				firstTick = committedSequence
			}
		}
	}
	entry := indexedCrossing{threshold: threshold.Value, rule: rule, firstTick: firstTick, upwardTrue: threshold.Above}
	tree := m.thresholdTree(threshold)
	*tree = insertCrossing(*tree, entry)
	if !threshold.Crossing && firstTick > committedSequence {
		if m.pending == nil {
			m.pending = make(map[int64][]indexedCrossing)
		}
		m.pending[firstTick] = append(m.pending[firstTick], entry)
	}
}

func (m *symbolMatcher) remove(symbol string, rule *rules.Rule) {
	for _, spec := range rule.StreamIndicators {
		if m.indicators[spec] == 1 {
			delete(m.indicators, spec)
		} else {
			m.indicators[spec]--
		}
	}
	threshold, ok := rule.Compiled.PriceThreshold()
	_, hasStart := rule.CrossingStart[symbol]
	if !ok || (threshold.Crossing && !hasStart) {
		m.generic = slices.DeleteFunc(m.generic, func(candidate *rules.Rule) bool { return candidate.ID == rule.ID })
		return
	}
	tree := m.thresholdTree(threshold)
	*tree = removeCrossing(*tree, indexedCrossing{threshold: threshold.Value, rule: rule})
	for firstTick, entries := range m.pending {
		remaining := slices.DeleteFunc(entries, func(entry indexedCrossing) bool { return entry.rule.ID == rule.ID })
		if len(remaining) == 0 {
			delete(m.pending, firstTick)
		} else {
			m.pending[firstTick] = remaining
		}
	}
}

func (m *symbolMatcher) thresholdTree(threshold rules.PriceThreshold) **crossingNode {
	if threshold.Crossing {
		if threshold.Above {
			return &m.above
		}
		return &m.below
	}
	// GT and LTE change truth across [low, high). GTE and LT use
	// (low, high]. These bounds are independent of the direction of travel.
	if threshold.Above != threshold.Inclusive {
		return &m.lowerClosed
	}
	return &m.upperClosed
}

// Initial observations remain pending until their checkpoints commit. On a
// retry the same sequence still evaluates the rule's first observation.
func (m *symbolMatcher) commitInitialObservations(sequence int64) {
	for first := range m.pending {
		if first <= sequence {
			delete(m.pending, first)
		}
	}
}

func (m *symbolMatcher) empty() bool {
	return len(m.generic) == 0 && m.above == nil && m.below == nil && m.lowerClosed == nil && m.upperClosed == nil
}

func (m *symbolMatcher) crossings(previous, current price.Value, previousSequence int64, visit func(*rules.Rule) bool) bool {
	fire := func(entry indexedCrossing) bool { return visit(entry.rule) }
	switch previous.Compare(current) {
	case -1:
		return visitCrossings(m.above, previous, current, true, previousSequence, fire)
	case 1:
		return visitCrossings(m.below, current, previous, false, previousSequence, fire)
	default:
		return true
	}
}

func (m *symbolMatcher) staticTransitions(state *SymbolState, current rules.Observation, incoming price.Value, fire func(*rules.Rule) bool) bool {
	for _, entry := range m.pending[state.Sequence] {
		if entry.rule.Compiled.Match(rules.Observation{}, current) {
			state.setMatch(entry.rule.ID, true)
			if !fire(entry.rule) {
				return false
			}
		}
	}
	direction := state.previous.Compare(incoming)
	if direction == 0 {
		return true
	}
	rising := direction < 0
	low, high := state.previous, incoming
	if !rising {
		low, high = high, low
	}
	change := func(entry indexedCrossing) bool {
		if entry.upwardTrue == rising {
			state.setMatch(entry.rule.ID, true)
			return fire(entry.rule)
		}
		state.removeMatch(entry.rule.ID)
		return true
	}
	previousSequence := state.Sequence - 1
	return visitCrossings(m.lowerClosed, low, high, true, previousSequence, change) &&
		visitCrossings(m.upperClosed, low, high, false, previousSequence, change)
}

// visitCrossings searches either [low, high) or (low, high]. It visits only
// a logarithmic search path and the thresholds in that range.
func visitCrossings(n *crossingNode, low, high price.Value, includeLow bool, sequence int64, visit func(indexedCrossing) bool) bool {
	if n == nil {
		return true
	}
	from := n.entry.threshold.Compare(low)
	to := n.entry.threshold.Compare(high)
	if from > 0 || (from == 0 && includeLow) {
		if !visitCrossings(n.left, low, high, includeLow, sequence, visit) {
			return false
		}
		if (to < 0 || (to == 0 && !includeLow)) && sequence >= n.entry.firstTick && !visit(n.entry) {
			return false
		}
	}
	if to < 0 || (to == 0 && !includeLow) {
		return visitCrossings(n.right, low, high, includeLow, sequence, visit)
	}
	return true
}

type crossingNode struct {
	entry       indexedCrossing
	left, right *crossingNode
	height      int
}

func compareEntry(a, b indexedCrossing) int {
	if order := a.threshold.Compare(b.threshold); order != 0 {
		return order
	}
	return strings.Compare(a.rule.ID, b.rule.ID)
}

func height(n *crossingNode) int {
	if n == nil {
		return 0
	}
	return n.height
}

func (n *crossingNode) updateHeight() {
	n.height = 1 + max(height(n.left), height(n.right))
}

func rotateLeft(n *crossingNode) *crossingNode {
	right := n.right
	n.right, right.left = right.left, n
	n.updateHeight()
	right.updateHeight()
	return right
}

func rotateRight(n *crossingNode) *crossingNode {
	left := n.left
	n.left, left.right = left.right, n
	n.updateHeight()
	left.updateHeight()
	return left
}

func balanceCrossing(n *crossingNode) *crossingNode {
	n.updateHeight()
	switch delta := height(n.left) - height(n.right); {
	case delta > 1:
		if height(n.left.right) > height(n.left.left) {
			n.left = rotateLeft(n.left)
		}
		return rotateRight(n)
	case delta < -1:
		if height(n.right.left) > height(n.right.right) {
			n.right = rotateRight(n.right)
		}
		return rotateLeft(n)
	default:
		return n
	}
}

func insertCrossing(n *crossingNode, entry indexedCrossing) *crossingNode {
	if n == nil {
		return &crossingNode{entry: entry, height: 1}
	}
	if compareEntry(entry, n.entry) < 0 {
		n.left = insertCrossing(n.left, entry)
	} else {
		n.right = insertCrossing(n.right, entry)
	}
	return balanceCrossing(n)
}

func removeCrossing(n *crossingNode, entry indexedCrossing) *crossingNode {
	if n == nil {
		return nil
	}
	switch order := compareEntry(entry, n.entry); {
	case order < 0:
		n.left = removeCrossing(n.left, entry)
	case order > 0:
		n.right = removeCrossing(n.right, entry)
	default:
		if n.left == nil {
			return n.right
		}
		if n.right == nil {
			return n.left
		}
		successor := n.right
		for successor.left != nil {
			successor = successor.left
		}
		n.entry = successor.entry
		n.right = removeCrossing(n.right, successor.entry)
	}
	return balanceCrossing(n)
}
