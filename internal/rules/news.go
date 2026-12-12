package rules

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const MaxNewsLookbackHours = 168

type NewsCondition struct {
	LookbackHours int `json:"lookback_hours"`
}

func compileNews(condition json.RawMessage, symbols []string) (*NewsCondition, error) {
	var root map[string]json.RawMessage
	if json.Unmarshal(condition, &root) != nil {
		return nil, nil // The regular condition compiler supplies the error.
	}
	raw, exists := root["news"]
	if !exists {
		return nil, nil
	}
	raw = bytes.TrimSpace(raw)
	if len(root) != 1 || len(raw) == 0 || raw[0] != '{' {
		return nil, errors.New("condition.news must be an object and the only condition key")
	}
	var news NewsCondition
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&news); err != nil {
		return nil, fmt.Errorf("invalid condition.news: %w", err)
	}
	if news.LookbackHours < 0 || news.LookbackHours > MaxNewsLookbackHours {
		return nil, fmt.Errorf("condition.news.lookback_hours must be between 0 and %d", MaxNewsLookbackHours)
	}
	for _, symbol := range symbols {
		if strings.HasPrefix(symbol, EvalPrefix) {
			return nil, errors.New("news rules require market symbols; EVAL: symbols have no news")
		}
	}
	return &news, nil
}

func (n NewsCondition) Lookback() time.Duration {
	return time.Duration(n.LookbackHours) * time.Hour
}
