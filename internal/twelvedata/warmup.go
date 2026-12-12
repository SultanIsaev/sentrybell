package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"sentrybell/internal/indicator"
)

const warmPageSize = 512

// Warm reads provider OHLC in UTC, excluding any bar that was still open
// when the response was requested. Subsequent pages walk backward.
func (c *Client) Warm(ctx context.Context, symbol, interval string, count int) ([]indicator.Candle, error) {
	step := indicator.Duration(interval)
	if step == 0 || count < 1 || count > indicator.MaxHistory {
		return nil, errors.New("invalid warm-up interval or candle count")
	}
	instrument, exchange, qualified := strings.Cut(symbol, ":")
	params := url.Values{
		"symbol": {instrument}, "interval": {interval}, "timezone": {"UTC"},
		"order": {"desc"}, "dp": {"11"}, "outputsize": {strconv.Itoa(warmPageSize)},
	}
	if qualified {
		params.Set("exchange", exchange)
	}
	var candles []indicator.Candle
	seen := make(map[int64]bool)
	for len(candles) < count {
		result, err := c.Get(ctx, "time_series", params, 30*time.Second)
		if err != nil {
			return nil, err
		}
		var payload struct {
			Values []struct {
				DateTime string `json:"datetime"`
				Open     string `json:"open"`
				High     string `json:"high"`
				Low      string `json:"low"`
				Close    string `json:"close"`
			} `json:"values"`
		}
		if err := json.Unmarshal(result.Body, &payload); err != nil {
			return nil, fmt.Errorf("decode warm-up candles: %w", err)
		}
		var oldest time.Time
		for _, row := range payload.Values {
			start, err := time.Parse("2006-01-02 15:04:05", row.DateTime)
			if err != nil {
				return nil, fmt.Errorf("decode warm-up timestamp: %w", err)
			}
			if oldest.IsZero() || start.Before(oldest) {
				oldest = start
			}
			if start.Add(step).After(result.FetchedAt) || seen[start.Unix()] {
				continue
			}
			open, openOK := candlePrice(row.Open)
			high, highOK := candlePrice(row.High)
			low, lowOK := candlePrice(row.Low)
			close, closeOK := candlePrice(row.Close)
			if !openOK || !highOK || !lowOK || !closeOK {
				return nil, fmt.Errorf("invalid warm-up OHLC at %s", row.DateTime)
			}
			candles = append(candles, indicator.Candle{Start: start, Open: open, High: high, Low: low, Close: close})
			seen[start.Unix()] = true
		}
		if len(payload.Values) < warmPageSize || oldest.IsZero() {
			break
		}
		end := oldest.Add(-time.Second).Format("2006-01-02 15:04:05")
		if end == params.Get("end_date") {
			return nil, errors.New("warm-up pagination did not advance")
		}
		params.Set("end_date", end)
	}
	candles = indicator.Merge(nil, candles)
	return candles[max(0, len(candles)-count):], nil
}

func candlePrice(input string) (float64, bool) {
	value, err := strconv.ParseFloat(input, 64)
	return value, err == nil && !math.IsNaN(value) && !math.IsInf(value, 0)
}
