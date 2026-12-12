package rules

import (
	"encoding/json"
	"testing"
)

func TestFundamentalOperandsUseSnapshotAndTreatMissingAsUnavailable(t *testing.T) {
	rule, err := Compile(Definition{Name: "profit", Symbols: []string{"ABC"}, Condition: json.RawMessage(`{"all":[
		{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gte","right":{"field":"earnings.earnings.0.eps_estimate"}},
		{"left":{"price":{}},"op":"crosses_above","right":{"field":"earnings.earnings.0.eps_actual"}}
	]}`)})
	if err != nil {
		t.Fatal(err)
	}
	specs := rule.Compiled.Fields()
	if !rule.Daily || len(specs) != 2 || specs[0] != "earnings.earnings.0.eps_actual" || specs[1] != "earnings.earnings.0.eps_estimate" {
		t.Fatalf("unexpected fundamental dependencies %v", specs)
	}
	fields := map[Field]float64{specs[0]: 10, specs[1]: 0}
	prior := Observation{Valid: true, Price: 10, Fields: fields}
	current := Observation{Valid: true, Price: 11, Fields: fields}
	if !rule.Compiled.Match(prior, current) {
		t.Fatal("snapshot should permit crossing with equality on previous bar")
	}
	delete(fields, specs[1])
	if rule.Compiled.Match(prior, current) {
		t.Fatal("missing EPS estimate was treated as numeric zero")
	}
}

func TestFundamentalFieldPathValidation(t *testing.T) {
	for _, path := range []string{"earnings", "earnings.", "../api_usage.credits", "api_usage.plan_limit", "earnings.earnings.-1.eps", "earnings..eps"} {
		if _, err := parseField(path); err == nil {
			t.Errorf("accepted invalid field %q", path)
		}
	}
	field, err := parseField("income_statement/consolidated.statements.0.sales")
	if err != nil {
		t.Fatal(err)
	}
	endpoint, parts := field.Parts()
	if endpoint != "income_statement/consolidated" || len(parts) != 3 || parts[1] != "0" {
		t.Fatalf("unexpected split %q %v", endpoint, parts)
	}
}
