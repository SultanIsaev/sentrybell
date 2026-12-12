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
	baseURL       = "https://api.twelvedata.com"
	minuteCredits = 610
	maxCached     = 256
	maxResponse   = 256 << 10
	maxConcurrent = 8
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

type Client struct {
	http *http.Client
	base string
	key  string
	now  func() time.Time

	mu        sync.Mutex
	cache     map[string]*list.Element
	lru       list.List
	inFlight  map[string]*call
	minute    time.Time
	used      int
	credits   int
	blockedTo time.Time
}

type Response struct {
	Body      []byte
	FetchedAt time.Time
}

type entry struct {
	key     string
	result  Response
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
		base: baseURL, key: key, now: time.Now, credits: minuteCredits,
		cache: make(map[string]*list.Element), inFlight: make(map[string]*call),
	}
}

// Get shares immutable responses and running requests across all users. Cache
// hits and waiters do not spend credits. The mutex owns cache, admission, and
// the provider's minute-aligned budget, but never covers network I/O.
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
	c.mu.Lock()
	now := c.now()
	if element := c.cache[cacheKey]; element != nil {
		item := element.Value.(entry)
		if now.Before(item.expires) {
			c.lru.MoveToFront(element)
			c.mu.Unlock()
			return item.result, nil
		}
		c.lru.Remove(element)
		delete(c.cache, cacheKey)
	}
	if ongoing := c.inFlight[cacheKey]; ongoing != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return Response{}, ctx.Err()
		case <-ongoing.done:
			return ongoing.result, ongoing.err
		}
	}
	minute := now.Truncate(time.Minute)
	if !minute.Equal(c.minute) {
		c.minute, c.used = minute, 0
	}
	if now.Before(c.blockedTo) || c.used >= c.credits {
		retryAt := maxTime(c.blockedTo, minute.Add(time.Minute))
		c.mu.Unlock()
		return Response{}, RateLimitError{RetryAt: retryAt}
	}
	if len(c.inFlight) >= maxConcurrent {
		c.mu.Unlock()
		return Response{}, ErrBusy
	}
	c.used++
	ongoing := &call{done: make(chan struct{})}
	c.inFlight[cacheKey] = ongoing
	c.mu.Unlock()

	body, err := c.fetch(ctx, cacheKey)
	result := Response{Body: body, FetchedAt: now}

	c.mu.Lock()
	defer c.mu.Unlock()
	var rate RateLimitError
	if errors.As(err, &rate) {
		c.blockedTo = maxTime(c.blockedTo, rate.RetryAt)
	}
	if err == nil && ttl > 0 {
		element := c.lru.PushFront(entry{key: cacheKey, result: result, expires: c.now().Add(ttl)})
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
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, c.nextMinute()
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxResponse {
		return nil, errors.New("Twelve Data response exceeds size limit")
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
