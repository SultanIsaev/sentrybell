package price

import (
	"cmp"
	"math"
)

const (
	scale   = 1e8
	maxSafe = 1 << 52
)

// Value uses eight decimal places when they round-trip without changing the
// input. Other prices keep their original float64 value and ordering.
type Value struct {
	units    int64
	fallback float64
	fixed    bool
}

func FromFloat(value float64) Value {
	units := math.Round(value * scale)
	if math.Abs(units) <= maxSafe && float64(int64(units))/scale == value {
		return Value{units: int64(units), fixed: true}
	}
	return Value{fallback: value}
}

func (v Value) compareFloat() float64 {
	if v.fixed {
		return float64(v.units) / scale
	}
	return v.fallback
}

func (v Value) Compare(other Value) int {
	if v.fixed && other.fixed {
		return cmp.Compare(v.units, other.units)
	}
	return cmp.Compare(v.compareFloat(), other.compareFloat())
}
