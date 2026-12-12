package news

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/twelvedata"
)

const pageSize = 3

type REST interface {
	Get(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error)
}

type Provider struct{ rest REST }

type release struct {
	ID       string `json:"id"`
	Datetime string `json:"datetime"`
	Title    string `json:"title"`
	Source   string `json:"source"`
}

func NewProvider(rest REST) *Provider { return &Provider{rest: rest} }

// Recent returns items even when a later page fails. The worker can commit
// those items and try the same window again without duplicating alerts.
func (p *Provider) Recent(ctx context.Context, target engine.NewsTarget) ([]engine.NewsItem, error) {
	symbol, exchange, qualified := strings.Cut(target.Symbol, ":")
	params := url.Values{
		"symbol": {symbol}, "outputsize": {strconv.Itoa(pageSize)},
		"timezone": {"UTC"}, "start_date": {target.Since.UTC().Format("2006-01-02T15:04:05")},
	}
	if qualified {
		params.Set("exchange", exchange)
	}
	var items []engine.NewsItem
	if err := p.collect(ctx, target.Since, params, &items); err != nil {
		return items, err
	}
	return items, nil
}

func (p *Provider) collect(ctx context.Context, since time.Time, params url.Values, items *[]engine.NewsItem) error {
	seen := make(map[string]bool)
	invalid := 0
	defer func() {
		slices.SortFunc(*items, func(a, b engine.NewsItem) int {
			if order := a.PublishedAt.Compare(b.PublishedAt); order != 0 {
				return order
			}
			return strings.Compare(a.ID, b.ID)
		})
	}()
	// The caller's per-symbol deadline and the shared credit budget bound
	// paging even when a provider returns a large burst of releases.
	for page := 1; ; page++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		params.Set("page", strconv.Itoa(page))
		response, err := p.rest.Get(ctx, "press_releases", params, 10*time.Second)
		var failure twelvedata.ResponseError
		if errors.As(err, &failure) && failure.Code == http.StatusNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		var payload struct {
			Releases json.RawMessage `json:"press_releases"`
		}
		if err := json.Unmarshal(response.Body, &payload); err != nil {
			return fmt.Errorf("decode press releases: %w", err)
		}
		if payload.Releases == nil {
			return errors.New("missing press_releases in Twelve Data response")
		}
		var releases []release
		if err := json.Unmarshal(payload.Releases, &releases); err != nil {
			return fmt.Errorf("decode press release page: %w", err)
		}
		for _, row := range releases {
			published, err := time.Parse(time.RFC3339Nano, row.Datetime)
			if err != nil {
				published, err = time.Parse("2006-01-02T15:04:05", row.Datetime)
			}
			if err != nil || row.ID == "" || len(row.ID) > 256 || strings.ContainsRune(row.ID, 0) {
				invalid++
				continue
			}
			if published.Before(since) || seen[row.ID] {
				continue
			}
			seen[row.ID] = true
			*items = append(*items, engine.NewsItem{
				ID: row.ID, PublishedAt: published.UTC(), Title: html.UnescapeString(row.Title), Source: row.Source,
			})
		}
		if len(releases) < pageSize {
			if invalid > 0 {
				return fmt.Errorf("%d press releases lacked valid IDs or publication timestamps", invalid)
			}
			return nil
		}
	}
}
