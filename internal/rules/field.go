package rules

import (
	"errors"
	"regexp"
	"strings"
)

// Field is a provider endpoint followed by a dotted JSON path.
type Field string

var (
	fieldEndpoint = regexp.MustCompile(`^[a-z][a-z0-9_]*(/[a-z][a-z0-9_]*){0,3}$`)
	fieldSegment  = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_-]*$`)
)

func parseField(input string) (Field, error) {
	if len(input) > 256 {
		return "", errors.New("field must contain at most 256 bytes")
	}
	endpoint, path, found := strings.Cut(input, ".")
	if !found || !fieldEndpoint.MatchString(endpoint) {
		return "", errors.New("field must specify a Twelve Data endpoint and a dotted path")
	}
	root, _, _ := strings.Cut(endpoint, "/")
	switch root {
	case "api_usage", "batch", "batch_requests":
		return "", errors.New("field must use a market data endpoint")
	}
	parts := strings.Split(path, ".")
	if len(parts) > 32 {
		return "", errors.New("field path must contain at most 32 components")
	}
	for _, part := range parts {
		if !fieldSegment.MatchString(part) {
			return "", errors.New("field path components must be object keys or nonnegative array indices")
		}
	}
	return Field(input), nil
}

func (f Field) Parts() (string, []string) {
	endpoint, path, _ := strings.Cut(string(f), ".")
	return endpoint, strings.Split(path, ".")
}

// Fields returns unique snapshot fields required by a compiled condition.
func (c *Condition) Fields() []Field {
	var fields []Field
	seen := make(map[Field]bool)
	c.visitOperands(func(operand operand) {
		if operand.field != "" && !seen[operand.field] {
			seen[operand.field] = true
			fields = append(fields, operand.field)
		}
	})
	return fields
}
