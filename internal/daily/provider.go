package daily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

const seriesTTL = 45 * time.Second

type REST interface {
	Get(context.Context, string, url.Values, time.Duration) (twelvedata.Response, error)
}

type Provider struct{ rest REST }

type seriesMeta struct {
	Type             string `json:"type"`
	Exchange         string `json:"exchange"`
	ExchangeTimezone string `json:"exchange_timezone"`
	MIC              string `json:"mic_code"`
}

type seriesResponse struct {
	Meta   seriesMeta                   `json:"meta"`
	Values []map[string]json.RawMessage `json:"values"`
}

type indicatorMetadata struct {
	Enabled *bool                      `json:"enable"`
	Options map[string]json.RawMessage `json:"parameters"`
	Outputs map[string]json.RawMessage `json:"output_values"`
}

func NewProvider(rest REST) *Provider { return &Provider{rest: rest} }

// Candles returns only closed observations, in ascending exchange-date order.
// A response cached during an open period cannot become a closed candle just
// because a later caller's clock has crossed a date or session boundary.
func (p *Provider) Candles(ctx context.Context, symbol string, points int, now time.Time) (History, error) {
	data, fetched, err := p.series(ctx, "time_series", symbol, "", points, nil)
	if err != nil {
		return History{}, classifyProviderError(err, "no daily candle data is available for this symbol")
	}
	meta := data.Meta
	loc, err := meta.location()
	if err != nil {
		return History{}, err
	}
	today := now.In(loc).Format(time.DateOnly)
	todayClosed := false
	if fetched.In(loc).Format(time.DateOnly) < today {
		end := now.In(loc).AddDate(0, 0, -1).Format(time.DateOnly)
		data, _, err = p.series(ctx, "time_series", symbol, end, points, nil)
		if err != nil {
			return History{}, err
		}
	}
	// Crypto and forex daily rows use the provider's UTC date and only close
	// at the next UTC day. Equity rows can close earlier on the same local date.
	if !meta.continuous() && hasDate(data.Values, today) {
		todayClosed, err = p.marketClosed(ctx, meta, loc, today)
		if err != nil {
			return History{}, err
		}
		if todayClosed {
			data, _, err = p.series(ctx, "time_series", symbol, today, points, nil)
			if err != nil {
				return History{}, err
			}
		}
	}

	candles := make([]Candle, 0, len(data.Values))
	seen := make(map[string]bool)
	for _, row := range data.Values {
		date, err := candleDate(row)
		if err != nil {
			return History{}, err
		}
		if date > today || (date == today && !todayClosed) || seen[date] {
			continue
		}
		close, ok := number(row["close"])
		if !ok {
			return History{}, fmt.Errorf("Twelve Data daily candle on %s has no numeric close", date)
		}
		candles = append(candles, Candle{Date: date, Close: close})
		seen[date] = true
	}
	slices.SortFunc(candles, func(a, b Candle) int { return strings.Compare(a.Date, b.Date) })
	return History{Candles: candles, InstrumentType: meta.Type}, nil
}

func (meta seriesMeta) continuous() bool {
	return meta.Type == "Digital Currency" || meta.Type == "Physical Currency"
}

func (meta seriesMeta) location() (*time.Location, error) {
	if meta.continuous() || meta.ExchangeTimezone == "" {
		return time.UTC, nil
	}
	return time.LoadLocation(meta.ExchangeTimezone)
}

func (p *Provider) marketClosed(ctx context.Context, meta seriesMeta, loc *time.Location, today string) (bool, error) {
	var params url.Values
	if meta.MIC != "" {
		params = url.Values{"code": {meta.MIC}}
	} else if meta.Exchange != "" {
		params = url.Values{"exchange": {meta.Exchange}}
	} else {
		return false, nil
	}
	response, err := p.rest.Get(ctx, "market_state", params, 10*time.Second)
	if err != nil {
		var rejected twelvedata.ResponseError
		if errors.As(err, &rejected) && (rejected.Code == http.StatusForbidden || rejected.Code == http.StatusNotFound) {
			return false, nil
		}
		return false, err
	}
	var markets []struct {
		Open       *bool  `json:"is_market_open"`
		TimeToOpen string `json:"time_to_open"`
	}
	if err := json.Unmarshal(response.Body, &markets); err != nil {
		return false, err
	}
	if len(markets) != 1 || markets[0].Open == nil || *markets[0].Open || response.FetchedAt.In(loc).Format(time.DateOnly) != today {
		return false, nil
	}
	delay, err := marketDelay(markets[0].TimeToOpen)
	if err != nil {
		return false, nil
	}
	// Before today's regular session, the next open is still today. After
	// closing (including early closes), the next open is a later local date.
	return response.FetchedAt.Add(delay).In(loc).Format(time.DateOnly) > today, nil
}

func marketDelay(text string) (time.Duration, error) {
	parts := strings.Split(text, ":")
	if len(parts) != 3 {
		return 0, errors.New("unavailable market opening time")
	}
	timeLeft, err := time.ParseDuration(parts[0] + "h" + parts[1] + "m" + parts[2] + "s")
	if timeLeft <= 0 {
		return 0, errors.New("unavailable market opening time")
	}
	return timeLeft, err
}

func (p *Provider) Indicators(ctx context.Context, symbol, end string, points int, specs []rules.Indicator) (map[rules.Indicator]map[string]float64, error) {
	result := make(map[rules.Indicator]map[string]float64, len(specs))
	response, err := p.rest.Get(ctx, "technical_indicators", nil, 12*time.Hour)
	if err != nil {
		return nil, err
	}
	var catalog struct {
		Data map[string]indicatorMetadata `json:"data"`
	}
	if err := json.Unmarshal(response.Body, &catalog); err != nil {
		return nil, err
	}
	if len(catalog.Data) == 0 {
		return nil, errors.New("Twelve Data returned an empty indicator catalog")
	}
	for _, spec := range specs {
		meta, ok := catalog.Data[spec.Name]
		if !ok || (meta.Enabled != nil && !*meta.Enabled) {
			return nil, engine.InputError(fmt.Sprintf("unknown or unavailable daily indicator %q", spec.Name))
		}
		field, err := outputField(spec, meta.Outputs)
		if err != nil {
			return nil, err
		}
		options, err := indicatorOptions(spec, meta.Options)
		if err != nil {
			return nil, err
		}
		data, _, err := p.series(ctx, spec.Name, symbol, end, points, options)
		var failure twelvedata.ResponseError
		if errors.As(err, &failure) && failure.Code == http.StatusNotFound {
			continue // A symbol with no values for this indicator cannot match it.
		}
		if err != nil {
			return nil, classifyProviderError(err, fmt.Sprintf("Twelve Data rejected parameters for %s", spec.Name))
		}
		values := make(map[string]float64, len(data.Values))
		for _, row := range data.Values {
			date, err := candleDate(row)
			if err != nil {
				return nil, err
			}
			if value, ok := number(row[field]); ok {
				values[date] = value
			}
		}
		result[spec] = values
	}
	return result, nil
}

func outputField(spec rules.Indicator, fields map[string]json.RawMessage) (string, error) {
	field := spec.Field
	if field == "" {
		if _, ok := fields[spec.Name]; ok {
			return spec.Name, nil
		}
		if spec.Name == "bbands" {
			field = "middle_band"
		} else if len(fields) == 1 {
			for only := range fields {
				return only, nil
			}
		}
	}
	if _, ok := fields[field]; ok {
		return field, nil
	}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return "", engine.InputError(fmt.Sprintf("indicator %s requires a valid field (%s)", spec.Name, strings.Join(keys, ", ")))
}

func indicatorOptions(spec rules.Indicator, allowed map[string]json.RawMessage) (url.Values, error) {
	var options map[string]any
	decoder := json.NewDecoder(strings.NewReader(spec.Options))
	decoder.UseNumber()
	if err := decoder.Decode(&options); err != nil {
		return nil, err
	}
	params := make(url.Values)
	for key, option := range options {
		if _, ok := allowed[key]; !ok {
			return nil, engine.InputError(fmt.Sprintf("%s does not support parameter %q", spec.Name, key))
		}
		switch key {
		case "apikey", "symbol", "exchange", "mic_code", "interval", "format", "order", "outputsize", "start_date", "end_date", "timezone", "prepost":
			return nil, engine.InputError(fmt.Sprintf("parameter %q is managed by the backtest", key))
		}
		switch v := option.(type) {
		case string:
			params.Set(key, v)
		case json.Number:
			params.Set(key, v.String())
		case bool:
			params.Set(key, strconv.FormatBool(v))
		default:
			return nil, engine.InputError(fmt.Sprintf("%s.%s must be a string, number or boolean", spec.Name, key))
		}
	}
	return params, nil
}

func (p *Provider) series(ctx context.Context, endpoint, symbol, end string, points int, params url.Values) (seriesResponse, time.Time, error) {
	if params == nil {
		params = make(url.Values)
	}
	setInstrument(params, symbol)
	params.Set("interval", "1day")
	params.Set("outputsize", strconv.Itoa(points))
	params.Set("order", "desc")
	if end != "" {
		params.Set("end_date", end)
	}
	response, err := p.rest.Get(ctx, endpoint, params, seriesTTL)
	if err != nil {
		return seriesResponse{}, time.Time{}, err
	}
	var data seriesResponse
	if err := json.Unmarshal(response.Body, &data); err != nil {
		return seriesResponse{}, time.Time{}, err
	}
	return data, response.FetchedAt, nil
}

func setInstrument(params url.Values, symbol string) {
	instrument, exchange, qualified := strings.Cut(symbol, ":")
	params.Set("symbol", instrument)
	if qualified {
		params.Set("exchange", exchange)
	}
}

func candleDate(row map[string]json.RawMessage) (string, error) {
	var date string
	if err := json.Unmarshal(row["datetime"], &date); err != nil {
		return "", errors.New("Twelve Data returned a candle without a date")
	}
	if _, err := time.Parse(time.DateOnly, date); err != nil {
		return "", fmt.Errorf("invalid daily candle date %q", date)
	}
	return date, nil
}

func hasDate(rows []map[string]json.RawMessage, date string) bool {
	for _, row := range rows {
		if string(row["datetime"]) == strconv.Quote(date) {
			return true
		}
	}
	return false
}

func number(raw json.RawMessage) (float64, bool) {
	text := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return 0, false
		}
	}
	return finiteNumber(text)
}

func finiteNumber(text string) (float64, bool) {
	value, err := strconv.ParseFloat(text, 64)
	return value, err == nil && !math.IsNaN(value) && !math.IsInf(value, 0)
}

func classifyProviderError(err error, advice string) error {
	var failure twelvedata.ResponseError
	if errors.As(err, &failure) && (failure.Code == http.StatusBadRequest || failure.Code == http.StatusNotFound) {
		return engine.InputError(advice)
	}
	return err
}
