package twelvedata

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sync"
	"time"
)

const (
	baseURL                 = "https://api.twelvedata.com"
	minuteCredits           = 610
	backgroundMinuteCredits = 500
	maxCached               = 256
	maxResponse             = 256 << 10
	maxConcurrent           = 8
	maxBackgroundConcurrent = 6
	negativeMarketStateTTL  = time.Minute
)

var providerEndpoint = regexp.MustCompile(`^[a-z][a-z0-9_]*(/[a-z][a-z0-9_]*){0,3}$`)

var (
	ErrDisabled = errors.New("daily market data is unavailable: TWELVE_DATA_API_KEY is not configured")
	ErrBusy     = errors.New("daily market data is busy; retry later")
)

type RateLimitError struct{ RetryAt time.Time }

func (e RateLimitError) Error() string { return "Twelve Data credit limit reached; retry next minute" }

type ResponseError struct{ Code int }

func (e ResponseError) Error() string {
	return fmt.Sprintf("Twelve Data rejected the market data request (code %d)", e.Code)
}

type backgroundContextKey struct{}

// Background marks proactive REST refreshes so interactive requests retain
// part of the minute's credits and access to provider connections.
func Background(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundContextKey{}, true)
}

type Stats struct {
	Minute          time.Time `json:"minute"`
	Used            int       `json:"used"`
	BackgroundUsed  int       `json:"background_used"`
	CreditLimit     int       `json:"credit_limit"`
	BackgroundLimit int       `json:"background_limit"`
	Charged         uint64    `json:"charged"`
	Provider429     uint64    `json:"provider_429"`
	CacheHits       uint64    `json:"cache_hits"`
	Shared          uint64    `json:"shared"`
	Deferred        uint64    `json:"deferred"`
	Busy            uint64    `json:"busy"`
	BlockedUntil    time.Time `json:"blocked_until"`
}

type Client struct {
	http *http.Client
	base string
	key  string
	now  func() time.Time

	mu       sync.Mutex
	cache    map[string]*list.Element
	lru      list.List
	inFlight map[string]*call
	stats    Stats
}

type Response struct {
	Body      []byte
	FetchedAt time.Time
}

type entry struct {
	key     string
	result  Response
	err     error
	expires time.Time
}

type call struct {
	done   chan struct{}
	result Response
	err    error
}

func New(key string) *Client {
	return &Client{
		http: &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		base: baseURL, key: key, now: time.Now,
		cache: make(map[string]*list.Element), inFlight: make(map[string]*call),
		stats: Stats{CreditLimit: minuteCredits, BackgroundLimit: backgroundMinuteCredits},
	}
}

// Get shares immutable responses and running requests across all users. Cache
// hits and waiters do not spend credits. A nonpositive TTL bypasses the cache
// while still sharing a running request. The mutex owns cache and admission
// and is released for network I/O.
func (c *Client) Get(ctx context.Context, endpoint string, params url.Values, ttl time.Duration) (Response, error) {
	if c.key == "" {
		return Response{}, ErrDisabled
	}
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	if !providerEndpoint.MatchString(endpoint) {
		return Response{}, errors.New("invalid Twelve Data endpoint")
	}
	cacheKey := "/" + endpoint + "?" + params.Encode()
	background, _ := ctx.Value(backgroundContextKey{}).(bool)
	c.mu.Lock()
	now := c.now()
	if element := c.cache[cacheKey]; element != nil {
		item := element.Value.(entry)
		if ttl > 0 && now.Before(item.expires) && now.Before(item.result.FetchedAt.Add(ttl)) {
			c.stats.CacheHits++
			c.lru.MoveToFront(element)
			c.mu.Unlock()
			return item.result, item.err
		}
		c.lru.Remove(element)
		delete(c.cache, cacheKey)
	}
	if ongoing := c.inFlight[cacheKey]; ongoing != nil {
		c.stats.Shared++
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return Response{}, ctx.Err()
		case <-ongoing.done:
			return ongoing.result, ongoing.err
		}
	}
	c.resetMinute(now)
	if now.Before(c.stats.BlockedUntil) || c.stats.Used >= minuteCredits || (background && c.stats.BackgroundUsed >= backgroundMinuteCredits) {
		c.stats.Deferred++
		retryAt := maxTime(c.stats.BlockedUntil, c.stats.Minute.Add(time.Minute))
		c.mu.Unlock()
		return Response{}, RateLimitError{RetryAt: retryAt}
	}
	if len(c.inFlight) >= maxConcurrent || (background && len(c.inFlight) >= maxBackgroundConcurrent) {
		c.stats.Busy++
		c.mu.Unlock()
		return Response{}, ErrBusy
	}
	c.stats.Used++
	c.stats.Charged++
	if background {
		c.stats.BackgroundUsed++
	}
	ongoing := &call{done: make(chan struct{})}
	c.inFlight[cacheKey] = ongoing
	c.mu.Unlock()

	body, err := c.fetch(ctx, cacheKey)
	result := Response{Body: body, FetchedAt: now}

	c.mu.Lock()
	defer c.mu.Unlock()
	var rate RateLimitError
	if errors.As(err, &rate) {
		c.stats.Provider429++
		c.stats.BlockedUntil = maxTime(c.stats.BlockedUntil, rate.RetryAt)
	}
	cacheTTL := responseTTL(endpoint, ttl, err)
	expires := now.Add(cacheTTL)
	if cacheTTL > 0 && c.now().Before(expires) {
		element := c.lru.PushFront(entry{key: cacheKey, result: result, err: err, expires: expires})
		c.cache[cacheKey] = element
		if c.lru.Len() > maxCached {
			oldest := c.lru.Back()
			delete(c.cache, oldest.Value.(entry).key)
			c.lru.Remove(oldest)
		}
	}
	delete(c.inFlight, cacheKey)
	ongoing.result, ongoing.err = result, err
	close(ongoing.done)
	return result, err
}

func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resetMinute(c.now())
	return c.stats
}

func (c *Client) resetMinute(now time.Time) {
	minute := now.UTC().Truncate(time.Minute)
	if minute.After(c.stats.Minute) {
		c.stats.Minute = minute
		c.stats.Used = 0
		c.stats.BackgroundUsed = 0
	}
	if !now.Before(c.stats.BlockedUntil) {
		c.stats.BlockedUntil = time.Time{}
	}
}

func responseTTL(endpoint string, ttl time.Duration, err error) time.Duration {
	if err == nil {
		return ttl
	}
	var responseError ResponseError
	if endpoint == "market_state" && errors.As(err, &responseError) &&
		(responseError.Code == http.StatusForbidden || responseError.Code == http.StatusNotFound) {
		return min(ttl, negativeMarketStateTTL)
	}
	return 0
}

func (c *Client) fetch(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "apikey "+c.key)
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, c.nextMinute()
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxResponse {
		return nil, errors.New("response from Twelve Data exceeds size limit")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, ResponseError{Code: resp.StatusCode}
	}
	// Some endpoints encode provider errors inside HTTP 200 responses.
	var envelope struct {
		Status string `json:"status"`
		Code   int    `json:"code"`
	}
	body = bytes.TrimSpace(body)
	if len(body) > 0 && body[0] == '[' {
		if !json.Valid(body) {
			return nil, errors.New("invalid Twelve Data JSON array")
		}
	} else if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, errors.New("invalid Twelve Data JSON object")
	}
	if envelope.Code == http.StatusTooManyRequests {
		return nil, c.nextMinute()
	}
	if envelope.Status == "error" {
		return nil, ResponseError{Code: envelope.Code}
	}
	return body, nil
}

func (c *Client) nextMinute() RateLimitError {
	return RateLimitError{RetryAt: c.now().Truncate(time.Minute).Add(time.Minute)}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
