package rules

import "sentrybell/internal/price"

type PriceThreshold struct {
	Value     price.Value
	Above     bool
	Inclusive bool
	Crossing  bool
}

// PriceThreshold recognizes price/literal comparisons and normalizes price
// to the left-hand operand. Other conditions use the tree evaluator.
func (c *Condition) PriceThreshold() (PriceThreshold, bool) {
	if c == nil {
		return PriceThreshold{}, false
	}
	var threshold PriceThreshold
	switch c.op {
	case "gt":
		threshold.Above = true
	case "gte":
		threshold.Above, threshold.Inclusive = true, true
	case "lt":
	case "lte":
		threshold.Inclusive = true
	case "crosses_above":
		threshold.Above, threshold.Crossing = true, true
	case "crosses_below":
		threshold.Crossing = true
	default:
		return PriceThreshold{}, false
	}
	switch {
	case c.left.price && c.right.literal():
		threshold.Value = price.FromFloat(c.right.value)
	case c.right.price && c.left.literal():
		threshold.Value = price.FromFloat(c.left.value)
		threshold.Above = !threshold.Above
	default:
		return PriceThreshold{}, false
	}
	return threshold, true
}

func (o operand) literal() bool {
	return !o.price && o.indicator == nil && o.field == ""
}
