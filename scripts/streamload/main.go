// Command streamload exercises a disposable loopback SentryBell instance.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	apiURL       = "http://127.0.0.1:58439"
	feedAddr     = "127.0.0.1:58440"
	rulesPerUser = 8
	maxProbes    = 32
)

var (
	symbols             int
	rounds              int
	ticksPerMillisecond int
)

type alert struct {
	ID        string    `json:"alert_id"`
	Symbol    string    `json:"symbol"`
	Triggered time.Time `json:"triggered_at"`
}

type control struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

type provider struct {
	claimed atomic.Bool
	ready   atomic.Int64
	start   chan struct{}
	done    chan error
	sent    atomic.Int64
}

func (p *provider) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	desired := make(map[string]bool)
	for {
		var msg control
		if err := wsjson.Read(r.Context(), conn, &msg); err != nil {
			return
		}
		switch msg.Action {
		case "subscribe", "unsubscribe":
			for _, symbol := range strings.Split(msg.Params.Symbols, ",") {
				desired[symbol] = msg.Action == "subscribe"
			}
			count := 0
			for _, on := range desired {
				if on {
					count++
				}
			}
			p.ready.Store(int64(count))
			if count == symbols && p.claimed.CompareAndSwap(false, true) {
				select {
				case <-r.Context().Done():
					return
				case <-p.start:
				}
				p.done <- p.flood(r.Context(), conn)
			}
		case "heartbeat":
			if wsjson.Write(r.Context(), conn, map[string]any{"event": "heartbeat", "status": "ok"}) != nil {
				return
			}
		}
	}
}

func sym(i int) string { return fmt.Sprintf("LOAD%04d", i) }

func (p *provider) flood(ctx context.Context, conn *websocket.Conn) error {
	// Keep the mock connected until every durable result has been queried.
	ctx, stop := context.WithTimeout(ctx, 4*time.Minute)
	defer stop()
	step := time.NewTicker(time.Millisecond)
	defer step.Stop()
	for n := 0; n < symbols*rounds; n++ {
		if n%ticksPerMillisecond == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-step.C:
			}
		}
		now := time.Now()
		msg := struct {
			Event     string      `json:"event"`
			Symbol    string      `json:"symbol"`
			Price     int         `json:"price"`
			Timestamp json.Number `json:"timestamp"`
		}{"price", sym(n % symbols), 99 + 2*(n/symbols%2), json.Number(fmt.Sprintf("%d.%09d", now.Unix(), now.Nanosecond()))}
		if err := wsjson.Write(ctx, conn, msg); err != nil {
			return err
		}
		p.sent.Add(1)
	}
	return nil
}

func user(i int) string { return fmt.Sprintf("scale-%03d", i) }

func call(ctx context.Context, method, path string, body any, into any) error {
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, apiURL+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	rsp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = rsp.Body.Close() }()
	if rsp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %s", method, path, rsp.Status)
	}
	if into == nil {
		_, err := io.Copy(io.Discard, rsp.Body)
		return err
	}
	return json.NewDecoder(rsp.Body).Decode(into)
}

func setup(ctx context.Context, i int) error {
	for j := range rulesPerUser {
		level := 100 + 10*j
		operator := "crosses_above"
		if j%2 == 0 {
			operator = "gt"
		}
		data := map[string]any{"name": "load threshold", "symbols": []string{sym((i + j*32) % symbols)}, "condition": map[string]any{
			"left":  map[string]any{"price": map[string]any{}},
			"op":    operator,
			"right": map[string]any{"value": level},
		}}
		if err := call(ctx, "POST", "/users/"+user(i)+"/rules", data, nil); err != nil {
			return err
		}
	}
	return nil
}

type histogram struct {
	Bounds []int64  `json:"upper_bound_ns"`
	Counts []uint64 `json:"buckets"`
	Count  uint64   `json:"count"`
	Total  uint64   `json:"total_ns"`
}

func (h histogram) report(label string, before histogram) {
	count := h.Count - before.Count
	if count == 0 {
		return
	}
	rank := (count*99 + 99) / 100
	var current uint64
	for i, n := range h.Counts {
		if i < len(before.Counts) {
			n -= before.Counts[i]
		}
		current += n
		if current >= rank && i < len(h.Bounds) {
			fmt.Printf("%s count=%d mean=%s p99_upper=%s\n", label, count, time.Duration((h.Total-before.Total)/count), time.Duration(h.Bounds[i]))
			return
		}
	}
}

type health struct {
	Feed struct {
		Source histogram `json:"source_to_receive"`
	} `json:"feed"`
	Engine struct {
		Accepted int64     `json:"accepted_ticks"`
		Stale    int64     `json:"stale_market_ticks"`
		Busy     int64     `json:"queue_rejections"`
		Commits  int64     `json:"persistence_operations"`
		Failed   int64     `json:"market_ticks_failed"`
		Queue    histogram `json:"market_queue"`
		Eval     histogram `json:"market_evaluation_per_batch"`
		Writer   histogram `json:"writer_queue"`
		TX       histogram `json:"transaction"`
		Commit   histogram `json:"market_receive_to_durable"`
	} `json:"engine"`
	Delivery struct {
		Clients       int       `json:"clients"`
		DispatchDrops int       `json:"dispatch_drops"`
		SlowDrops     int       `json:"slow_client_drops"`
		Live          histogram `json:"market_receive_to_websocket"`
	} `json:"delivery"`
}

func main() {
	flag.IntVar(&symbols, "users", 512, "number of users and symbols, up to 2000")
	flag.IntVar(&rounds, "rounds", 96, "ticks per symbol, a positive even number up to 2000")
	flag.IntVar(&ticksPerMillisecond, "ticks-per-ms", 12, "offered ticks per millisecond")
	flag.Parse()
	if symbols < 1 || symbols > 2000 || rounds < 2 || rounds > 2000 || rounds%2 != 0 || ticksPerMillisecond <= 0 {
		log.Fatal("expected 1–2000 users, an even round count from 2 to 2000, and a positive tick rate")
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Minute)
	defer stop()
	src := &provider{start: make(chan struct{}), done: make(chan error, 1)}
	listener, err := net.Listen("tcp", feedAddr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: http.HandlerFunc(src.serve), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	defer func() { _ = server.Close() }()
	var healthBefore health
	for tries := 0; ; tries++ {
		if call(ctx, "GET", "/healthz", nil, &healthBefore) == nil {
			break
		}
		if tries > 40 {
			return errors.New("SentryBell did not become ready")
		}
		time.Sleep(250 * time.Millisecond)
	}
	if err := parallel(symbols, 8, func(i int) error { return setup(ctx, i) }); err != nil {
		return err
	}
	for src.ready.Load() != int64(symbols) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := call(ctx, "GET", "/healthz", nil, &healthBefore); err != nil {
		return err
	}

	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	probeCount := min(symbols, maxProbes)
	var probes sync.WaitGroup
	observed := make(chan time.Duration, probeCount*rounds)
	probeErr := make(chan error, probeCount)
	for i := range probeCount {
		conn, _, err := websocket.Dial(ctx, "ws://127.0.0.1:58439/users/"+user(i)+"/alerts/live", nil)
		if err != nil {
			return err
		}
		probes.Go(func() {
			defer func() { _ = conn.CloseNow() }()
			for range rounds / 2 {
				var event alert
				if err := wsjson.Read(probeCtx, conn, &event); err != nil {
					probeErr <- err
					return
				}
				if event.Symbol != sym(i) {
					probeErr <- fmt.Errorf("user %d saw symbol %s", i, event.Symbol)
					return
				}
				observed <- time.Since(event.Triggered)
			}
		})
	}
	started := time.Now()
	close(src.start)
	select {
	case err := <-src.done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	sending := time.Since(started)
	var done health
	drainDeadline := time.Now().Add(5 * time.Second)
	for {
		if err := call(ctx, "GET", "/healthz", nil, &done); err != nil {
			return err
		}
		if time.Now().After(drainDeadline) {
			return fmt.Errorf("drain timeout accepted=%d expected=%d busy=%d stale=%d market_failures=%d dispatch_drops=%d", done.Engine.Accepted, symbols*rounds, done.Engine.Busy, done.Engine.Stale, done.Engine.Failed, done.Delivery.DispatchDrops)
		}
		if done.Engine.Accepted-healthBefore.Engine.Accepted == int64(symbols*rounds) {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("tick count %d/%d: %w", done.Engine.Accepted, symbols*rounds, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	drained := time.Since(started)
	probesDone := make(chan struct{})
	go func() { probes.Wait(); close(probesDone) }()
	select {
	case <-probesDone:
	case <-time.After(5 * time.Second):
		cancelProbe()
		<-probesDone
		return fmt.Errorf("only %d/%d live events arrived", len(observed), probeCount*rounds/2)
	}
	close(probeErr)
	for err := range probeErr {
		return err
	}
	close(observed)
	values := make([]time.Duration, 0)
	for delay := range observed {
		values = append(values, delay)
	}
	slices.Sort(values)
	var events int64
	if err := parallel(symbols, 8, func(i int) error {
		var result struct{ Alerts []alert }
		if err := call(ctx, "GET", "/users/"+user(i)+"/alerts", nil, &result); err != nil {
			return err
		}
		if len(result.Alerts) != rounds/2 {
			return fmt.Errorf("user %d received %d alerts, want %d", i, len(result.Alerts), rounds/2)
		}
		ids := map[string]bool{}
		for _, a := range result.Alerts {
			if ids[a.ID] || a.Symbol != sym(i) {
				return fmt.Errorf("unexpected history alert: %v", a)
			}
			ids[a.ID] = true
		}
		atomic.AddInt64(&events, int64(len(ids)))
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("users=%d rules=%d symbols=%d ticks=%d history_alerts=%d websocket_alerts=%d\n", symbols, symbols*rulesPerUser, symbols, src.sent.Load(), events, len(values))
	fmt.Printf("sending=%s drain=%s arrival_rate=%.0f/s PostgreSQL_operations=%d queue_rejections=%d stale=%d market_failures=%d dispatch_drops=%d slow_client_drops=%d\n", sending, drained, float64(src.sent.Load())/sending.Seconds(), done.Engine.Commits-healthBefore.Engine.Commits, done.Engine.Busy, done.Engine.Stale, done.Engine.Failed, done.Delivery.DispatchDrops, done.Delivery.SlowDrops)
	fmt.Printf("source_to_durable_websocket p50=%s p99=%s max=%s\n", values[len(values)/2], values[(len(values)*99+99)/100-1], values[len(values)-1])
	if err := call(ctx, "GET", "/healthz", nil, &done); err != nil {
		return err
	}
	done.Feed.Source.report("source_to_receive", healthBefore.Feed.Source)
	done.Engine.Queue.report("market_queue", healthBefore.Engine.Queue)
	done.Engine.Eval.report("market_evaluation_per_batch", healthBefore.Engine.Eval)
	done.Engine.Writer.report("writer_queue", healthBefore.Engine.Writer)
	done.Engine.TX.report("transaction", healthBefore.Engine.TX)
	done.Engine.Commit.report("market_receive_to_durable", healthBefore.Engine.Commit)
	done.Delivery.Live.report("market_receive_to_websocket", healthBefore.Delivery.Live)
	return nil
}

func parallel(total, workers int, run func(int) error) error {
	var group sync.WaitGroup
	var next atomic.Int64
	errs := make(chan error, workers)
	for range workers {
		group.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= total {
					return
				}
				if err := run(i); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	group.Wait()
	close(errs)
	for err := range errs {
		return err
	}
	return nil
}
