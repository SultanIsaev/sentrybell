package engine

import (
	"slices"
	"strings"

	"sentrybell/internal/price"
	"sentrybell/internal/rules"
)

type symbolMatcher struct {
	generic    []*rules.Rule
	indicators map[rules.Indicator]int
	above      *crossingNode
	below      *crossingNode
}

type indexedCrossing struct {
	threshold price.Value
	rule      *rules.Rule
	firstTick int64
}

func (m *symbolMatcher) add(symbol string, rule *rules.Rule) {
	if len(rule.StreamIndicators) > 0 {
		if m.indicators == nil {
			m.indicators = make(map[rules.Indicator]int)
		}
		for _, spec := range rule.StreamIndicators {
			m.indicators[spec]++
		}
	}
	threshold, above, ok := rule.Compiled.PriceCrossing()
	firstTick, hasStart := rule.CrossingStart[symbol]
	if !ok || !hasStart {
		m.generic = append(m.generic, rule)
		return
	}
	entry := indexedCrossing{threshold: threshold, rule: rule, firstTick: firstTick}
	if above {
		m.above = insertCrossing(m.above, entry)
	} else {
		m.below = insertCrossing(m.below, entry)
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
	threshold, above, ok := rule.Compiled.PriceCrossing()
	if _, hasStart := rule.CrossingStart[symbol]; !ok || !hasStart {
		m.generic = slices.DeleteFunc(m.generic, func(candidate *rules.Rule) bool { return candidate.ID == rule.ID })
		return
	}
	entry := indexedCrossing{threshold: threshold, rule: rule}
	if above {
		m.above = removeCrossing(m.above, entry)
	} else {
		m.below = removeCrossing(m.below, entry)
	}
}

func (m *symbolMatcher) empty() bool {
	return len(m.generic) == 0 && m.above == nil && m.below == nil
}

func (m *symbolMatcher) crossings(previous, current price.Value, previousSequence int64, visit func(*rules.Rule) bool) bool {
	switch previous.Compare(current) {
	case -1:
		return visitCrossings(m.above, previous, current, true, previousSequence, visit)
	case 1:
		return visitCrossings(m.below, current, previous, false, previousSequence, visit)
	default:
		return true
	}
}

// visitCrossings searches [low, high) for an upward move and (low, high]
// for a downward move. It visits only a logarithmic search path and matches.
func visitCrossings(n *crossingNode, low, high price.Value, includeLow bool, sequence int64, visit func(*rules.Rule) bool) bool {
	if n == nil {
		return true
	}
	from := n.entry.threshold.Compare(low)
	to := n.entry.threshold.Compare(high)
	if from > 0 || (from == 0 && includeLow) {
		if !visitCrossings(n.left, low, high, includeLow, sequence, visit) {
			return false
		}
		if (to < 0 || (to == 0 && !includeLow)) && sequence >= n.entry.firstTick && !visit(n.entry.rule) {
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
