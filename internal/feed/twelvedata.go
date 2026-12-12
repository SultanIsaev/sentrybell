package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"sentrybell/internal/engine"
	"sentrybell/internal/latency"
)

const DefaultURL = "wss://ws.twelvedata.com/v1/quotes/price"

const maxRetainedBuffer = 64 << 10

type Consumer interface {
	Subscriptions() []string
	EnqueueMarket(context.Context, engine.Tick) error
}

type Feed struct {
	URL    string
	APIKey string
	Logger *slog.Logger

	connected atomic.Bool
	ticks     atomic.Uint64
	rejected  atomic.Uint64
	sessions  atomic.Uint64
	sourceAge latency.Histogram
}

type Stats struct {
	Connected bool             `json:"connected"`
	Ticks     uint64           `json:"ticks"`
	Rejected  uint64           `json:"rejected_frames_or_ticks"`
	Sessions  uint64           `json:"sessions"`
	SourceAge latency.Snapshot `json:"source_to_receive"`
}

type instrument struct {
	Symbol   string `json:"symbol"`
	Exchange string `json:"exchange"`
}

type message struct {
	instrument
	Event     string       `json:"event"`
	Status    string       `json:"status"`
	Timestamp json.Number  `json:"timestamp"`
	Price     *float64     `json:"price"`
	Fails     []instrument `json:"fails"`
	received  time.Time
}

type command struct {
	Action string `json:"action"`
	Params *struct {
		Symbols string `json:"symbols"`
	} `json:"params,omitempty"`
}

func (f *Feed) Stats() Stats {
	return Stats{f.connected.Load(), f.ticks.Load(), f.rejected.Load(), f.sessions.Load(), f.sourceAge.Snapshot()}
}

func (f *Feed) Run(ctx context.Context, consumer Consumer) {
	delay := 250 * time.Millisecond
	for ctx.Err() == nil {
		started := time.Now()
		f.session(ctx, consumer)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= 15*time.Second {
			delay = 250 * time.Millisecond
		}
		f.Logger.Warn("market feed disconnected or unavailable", "retry_max", delay)
		timer := time.NewTimer(delay/2 + rand.N(delay/2))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(2*delay, 5*time.Second)
	}
}

func (f *Feed) session(parent context.Context, consumer Consumer) {
	dialCtx, stopDial := context.WithTimeout(parent, 5*time.Second)
	header := make(http.Header)
	if f.APIKey != "" {
		header.Set("X-TD-APIKEY", f.APIKey)
	}
	conn, _, err := websocket.Dial(dialCtx, f.URL, &websocket.DialOptions{HTTPHeader: header})
	stopDial()
	if err != nil {
		return
	}

	ctx, cancel := context.WithCancel(parent)
	conn.SetReadLimit(512 << 10)
	frames := make(chan message, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(frames)
		f.read(ctx, conn, frames)
	}()
	f.sessions.Add(1)
	f.connected.Store(true)
	defer func() {
		f.connected.Store(false)
		cancel()
		_ = conn.CloseNow()
		<-done
	}()

	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()
	refresh := time.NewTicker(250 * time.Millisecond)
	defer refresh.Stop()
	retry := time.NewTicker(15 * time.Second)
	defer retry.Stop()

	sent := make(map[string]bool)
	failures := make(map[string]bool)
	lastFrame := time.Now()
	awaitingHeartbeat := false
	if err := synchronize(ctx, conn, consumer, sent, failures); err != nil {
		return
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case frame, open := <-frames:
			if !open {
				return
			}
			lastFrame = time.Now()
			switch frame.Event {
			case "heartbeat":
				awaitingHeartbeat = false
			case "price":
				if !f.applyPrice(ctx, consumer, frame, sent) {
					return
				}
			case "subscribe-status":
				for _, item := range frame.Fails {
					for _, symbol := range instrumentNames(item) {
						if sent[symbol] {
							failures[symbol] = true
						}
					}
				}
				if len(frame.Fails) > 0 || frame.Status == "error" {
					f.Logger.Warn("market subscription rejected", "failed", len(frame.Fails), "status", frame.Status)
				}
				if frame.Status == "error" && len(frame.Fails) == 0 {
					return
				}
			}
		case <-refresh.C:
			if err := synchronize(ctx, conn, consumer, sent, failures); err != nil {
				return
			}
		case <-retry.C:
			for symbol := range failures {
				delete(sent, symbol)
			}
			clear(failures)
		case <-heartbeat.C:
			if (awaitingHeartbeat && time.Since(lastFrame) >= 10*time.Second) ||
				write(ctx, conn, command{Action: "heartbeat"}) != nil {
				return
			}
			awaitingHeartbeat = true
		}
	}
}

func (f *Feed) read(ctx context.Context, conn *websocket.Conn, out chan<- message) {
	var buffer bytes.Buffer
	for {
		kind, reader, err := conn.Reader(ctx)
		if err != nil {
			return
		}
		frame, valid, err := readFrame(&buffer, reader, kind == websocket.MessageText)
		if err != nil {
			return
		}
		if !valid {
			f.rejected.Add(1)
			continue
		}
		frame.received = time.Now()
		select {
		case <-ctx.Done():
			return
		case out <- frame:
		}
	}
}

// Typed JSON fields own their data, so callers may reuse the buffer as
// soon as decoding returns, even if a decoded frame is still queued.
func readFrame(buffer *bytes.Buffer, reader io.Reader, text bool) (message, bool, error) {
	buffer.Reset()
	if _, err := buffer.ReadFrom(reader); err != nil {
		return message{}, false, err
	}
	var frame message
	valid := text && json.Unmarshal(buffer.Bytes(), &frame) == nil && frame.Event != ""
	if buffer.Cap() > maxRetainedBuffer {
		*buffer = bytes.Buffer{}
	}
	return frame, valid, nil
}

func (f *Feed) applyPrice(ctx context.Context, consumer Consumer, frame message, sent map[string]bool) bool {
	at, ok := unixTime(frame.Timestamp.String())
	if !ok || frame.Price == nil {
		f.rejected.Add(1)
		return true
	}
	for _, symbol := range instrumentNames(frame.instrument) {
		if !sent[symbol] {
			continue
		}
		tick := engine.Tick{Symbol: symbol, Price: *frame.Price, Time: at, ReceivedAt: frame.received}
		f.sourceAge.Observe(frame.received.Sub(at))
		for {
			err := consumer.EnqueueMarket(ctx, tick)
			switch {
			case err == nil:
				f.ticks.Add(1)
			case errors.Is(err, engine.ErrBusy):
				timer := time.NewTimer(10 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return false
				case <-timer.C:
				}
				continue
			case errors.Is(err, engine.ErrStaleMarket):
				f.rejected.Add(1)
			default:
				f.rejected.Add(1)
				return false
			}
			break
		}
	}
	return true
}

func instrumentNames(item instrument) []string {
	base := strings.ToUpper(strings.TrimSpace(item.Symbol))
	if item.Exchange == "" {
		return []string{base}
	}
	return []string{base, base + ":" + strings.ToUpper(strings.TrimSpace(item.Exchange))}
}

func unixTime(input string) (time.Time, bool) {
	seconds, fraction, _ := strings.Cut(input, ".")
	sec, err := strconv.ParseInt(seconds, 10, 64)
	if err != nil || sec <= 0 || sec > 253402300799 || len(fraction) > 9 {
		return time.Time{}, false
	}
	nanos, err := strconv.ParseInt(fraction+strings.Repeat("0", 9-len(fraction)), 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(sec, nanos).UTC(), true
}

func synchronize(ctx context.Context, conn *websocket.Conn, consumer Consumer, sent, failures map[string]bool) error {
	desired := consumer.Subscriptions()
	var remove, add []string
	for symbol := range sent {
		if _, ok := slices.BinarySearch(desired, symbol); !ok {
			remove = append(remove, symbol)
		}
	}
	for _, symbol := range desired {
		if !sent[symbol] {
			add = append(add, symbol)
		}
	}
	if len(remove) > 0 {
		slices.Sort(remove)
		if err := writeSymbols(ctx, conn, "unsubscribe", remove); err != nil {
			return err
		}
		for _, symbol := range remove {
			delete(sent, symbol)
			delete(failures, symbol)
		}
	}
	if len(add) > 0 {
		if err := writeSymbols(ctx, conn, "subscribe", add); err != nil {
			return err
		}
		for _, symbol := range add {
			sent[symbol] = true
		}
	}
	return nil
}

func writeSymbols(ctx context.Context, conn *websocket.Conn, action string, symbols []string) error {
	cmd := command{Action: action}
	cmd.Params = &struct {
		Symbols string `json:"symbols"`
	}{Symbols: strings.Join(symbols, ",")}
	return write(ctx, conn, cmd)
}

func write(ctx context.Context, conn *websocket.Conn, cmd command) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return wsjson.Write(ctx, conn, cmd)
}
