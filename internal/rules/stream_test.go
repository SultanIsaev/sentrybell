package rules

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestStreamAndDailyDomainsCannotMix(t *testing.T) {
	stream := `{"left":{"indicator":{"name":"sma","interval":"5min","time_period":10}},"op":"gt","right":{"value":1}}`
	daily := `{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":30}}`
	field := `{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"value":0}}`
	for _, other := range []string{daily, field} {
		def := Definition{Name: "mixed", Symbols: []string{"BTC/USD"}, Condition: json.RawMessage(`{"all":[` + stream + "," + other + "]}")}
		if _, err := Compile(def); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
			t.Fatalf("mixed rule returned %v", err)
		}
	}
	compiled, err := Compile(Definition{Name: "eval stream", Symbols: []string{"EVAL:A"}, Condition: json.RawMessage(stream)})
	if err != nil || compiled.Daily || len(compiled.StreamIndicators) != 1 {
		t.Fatalf("stream rule: %+v, %v", compiled.StreamIndicators, err)
	}
}
