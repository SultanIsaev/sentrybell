package price

import (
	"cmp"
	"math"
	"testing"
)

func TestFixedAndFallbackPricesKeepOriginalOrdering(t *testing.T) {
	values := []float64{-9e12, -123.125, -0.000000001, 0, 0.00000000001, 0.12345678, math.Nextafter(0.12345678, 1), 441923.45678901, 1e17}
	for _, a := range values {
		for _, b := range values {
			if got, want := FromFloat(a).Compare(FromFloat(b)), cmp.Compare(a, b); got != want {
				t.Fatalf("compare %.18g %.18g was %d, want %d", a, b, got, want)
			}
		}
	}
	if !FromFloat(0.12345678).fixed || FromFloat(0.00000000001).fixed {
		t.Fatal("expected decimal price to use integer units and fine price to keep the original value")
	}
}
