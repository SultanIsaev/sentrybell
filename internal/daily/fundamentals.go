package daily

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

const fundamentalsTTL = 18 * time.Hour

// Fundamentals reads each distinct provider document once per symbol. The
// resulting map is immutable during a backtest and shared by every candle.
func (p *Provider) Fundamentals(ctx context.Context, symbol, instrumentType string, fields []rules.Field) (map[rules.Field]float64, error) {
	values := make(map[rules.Field]float64)
	documents := make(map[string]any)
	for _, field := range fields {
		endpoint, path := field.Parts()
		if !fundamentalApplicable(endpoint, instrumentType) {
			continue
		}
		doc, ok := documents[endpoint]
		if !ok {
			params := make(url.Values)
			setInstrument(params, symbol)
			response, err := p.rest.Get(ctx, endpoint, params, fundamentalsTTL)
			var rejected twelvedata.ResponseError
			switch {
			case errors.As(err, &rejected) && rejected.Code == http.StatusNotFound:
				documents[endpoint] = nil
				continue
			case err != nil:
				return nil, fmt.Errorf("%s: %w", endpoint, err)
			}
			decoder := json.NewDecoder(bytes.NewReader(response.Body))
			decoder.UseNumber()
			if err := decoder.Decode(&doc); err != nil {
				return nil, fmt.Errorf("%s: invalid fundamental JSON: %w", endpoint, err)
			}
			documents[endpoint] = doc
		}
		if value, ok := fieldNumber(fieldRoot(doc, endpoint, path[0]), path); ok {
			values[field] = value
		}
	}
	return values, nil
}

func fundamentalApplicable(endpoint, instrumentType string) bool {
	// The task defines company earnings as unavailable for ETFs. The provider
	// can return EPS rows for fund symbols, so use instrument metadata rather
	// than trusting the mere presence of an earnings array.
	if endpoint == "earnings" {
		switch instrumentType {
		case "ETF", "Mutual Fund", "Closed-end Fund", "Bond Fund", "Money Market Fund",
			"Exchange-Traded Note", "Digital Currency", "Physical Currency":
			return false
		}
	}
	return true
}

// Some endpoint responses wrap their data under the endpoint name. The
// contract's statistics example omits this wrapper, while the earnings
// example includes it. Prefer explicit top-level keys, including null values.
func fieldRoot(doc any, endpoint, firstKey string) any {
	root, ok := doc.(map[string]any)
	if !ok {
		return doc
	}
	if _, explicit := root[firstKey]; explicit {
		return doc
	}
	wrapper, _, _ := strings.Cut(endpoint, "/")
	if inner, exists := root[wrapper]; exists {
		return inner
	}
	return doc
}

func fieldNumber(node any, path []string) (float64, bool) {
	for _, part := range path {
		switch container := node.(type) {
		case map[string]any:
			node = container[part]
		case []any:
			index, err := strconv.ParseUint(part, 10, 64)
			if err != nil || index >= uint64(len(container)) {
				return 0, false
			}
			node = container[index]
		default:
			return 0, false
		}
	}
	switch leaf := node.(type) {
	case json.Number:
		return finiteNumber(leaf.String())
	case string:
		return finiteNumber(leaf)
	default:
		return 0, false
	}
}
