package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"sentrybell/internal/rules"
)

const maxNewsSymbols = 128

type NewsTarget struct {
	Symbol string
	Since  time.Time
}

type NewsItem struct {
	ID          string
	PublishedAt time.Time
	Title       string
	Source      string
}

type NewsWrite struct {
	Symbol      string
	ItemID      string
	TriggeredAt time.Time
	DetectedAt  time.Time
	Values      json.RawMessage
	RuleIDs     []string
	UserIDs     []string
}

// NewsTargets returns a copy. Provider requests run outside the gate, and
// ApplyNews rechecks active rules when a response arrives.
func (e *Engine) NewsTargets(ctx context.Context) ([]NewsTarget, error) {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	cutoff := e.now().UTC().Add(-rules.MaxNewsLookbackHours * time.Hour)
	targets := make([]NewsTarget, 0, len(e.byNewsSymbol))
	for symbol, subscriptions := range e.byNewsSymbol {
		var first time.Time
		for i, rule := range subscriptions {
			since := rule.CreatedAt.Add(-rule.News.Lookback())
			if i == 0 || since.Before(first) {
				first = since
			}
		}
		if first.Before(cutoff) {
			first = cutoff
		}
		targets = append(targets, NewsTarget{Symbol: symbol, Since: first})
	}
	slices.SortFunc(targets, func(a, b NewsTarget) int { return strings.Compare(a.Symbol, b.Symbol) })
	return targets, nil
}

func (e *Engine) ApplyNews(ctx context.Context, symbol string, item NewsItem) error {
	unlock, err := e.acquire(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	now := e.now().UTC().Truncate(time.Microsecond)
	published := item.PublishedAt.UTC()
	if item.ID == "" || published.After(now) || published.Before(now.Add(-rules.MaxNewsLookbackHours*time.Hour)) {
		return nil
	}
	write := NewsWrite{
		Symbol: symbol, ItemID: item.ID, TriggeredAt: published, DetectedAt: now,
	}
	for _, rule := range e.byNewsSymbol[symbol] {
		if published.Before(rule.CreatedAt.Add(-rule.News.Lookback())) {
			continue
		}
		write.RuleIDs = append(write.RuleIDs, rule.ID)
		write.UserIDs = append(write.UserIDs, rule.User)
	}
	if len(write.RuleIDs) == 0 {
		return nil
	}
	write.Values, err = json.Marshal(struct {
		NewsID string `json:"news_id"`
		Title  string `json:"title"`
		Source string `json:"source,omitempty"`
	}{item.ID, item.Title, item.Source})
	if err != nil {
		return err
	}
	return e.commit(ctx, Change{News: &write})
}
