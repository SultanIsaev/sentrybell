package rules

import "sentrybell/internal/price"

// PriceCrossing recognizes the leaf rules that can use the live threshold
// index. Their truth cannot be true on consecutive observations.
func (c *Condition) PriceCrossing() (threshold price.Value, above, ok bool) {
	if c == nil || (c.op != "crosses_above" && c.op != "crosses_below") {
		return price.Value{}, false, false
	}
	above = c.op == "crosses_above"
	switch {
	case c.left.price && c.right.literal():
		return price.FromFloat(c.right.value), above, true
	case c.right.price && c.left.literal():
		return price.FromFloat(c.left.value), !above, true
	default:
		return price.Value{}, false, false
	}
}

func (o operand) literal() bool {
	return !o.price && o.indicator == nil && o.field == ""
}
