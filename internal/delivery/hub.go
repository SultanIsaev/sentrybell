package delivery

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"sentrybell/internal/engine"
	"sentrybell/internal/latency"
)

const (
	dispatchCapacity = engine.MaxAlertsPerCommit
	clientCapacity   = 32
	maxClients       = 256
	maxUserClients   = 16
)

type Hub struct {
	queue chan engine.Alert
	done  chan struct{}

	mu      sync.Mutex
	users   map[string]map[chan engine.Alert]struct{}
	clients int
	stopped bool

	dispatchDrops atomic.Uint64
	slowDrops     atomic.Uint64
	delivered     latency.Histogram
}

type Stats struct {
	Clients       int              `json:"clients"`
	Queued        int              `json:"queued"`
	DispatchDrops uint64           `json:"dispatch_drops"`
	SlowDrops     uint64           `json:"slow_client_drops"`
	Delivered     latency.Snapshot `json:"market_receive_to_websocket"`
}

func New() *Hub {
	return &Hub{
		queue: make(chan engine.Alert, dispatchCapacity), done: make(chan struct{}),
		users: make(map[string]map[chan engine.Alert]struct{}),
	}
}

// Publish is called only after persistence. Even a paused dispatcher cannot
// block a database commit or delay the evaluator's durable acknowledgment.
func (h *Hub) Publish(alerts []engine.Alert) {
	for _, alert := range alerts {
		select {
		case <-h.done:
			return
		case h.queue <- alert:
		default:
			h.dispatchDrops.Add(1)
		}
	}
}

func (h *Hub) Run(ctx context.Context) {
	defer h.close()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case alert := <-h.queue:
			h.dispatch(alert)
		}
	}
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return Stats{Clients: h.clients, Queued: len(h.queue), DispatchDrops: h.dispatchDrops.Load(), SlowDrops: h.slowDrops.Load(), Delivered: h.delivered.Snapshot()}
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	user := r.PathValue("user_id")
	inbox := h.subscribe(user)
	if inbox == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "live alert connection limit reached"})
		return
	}
	defer h.unsubscribe(user, inbox)

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	ctx := conn.CloseRead(r.Context())
	for {
		select {
		case <-ctx.Done():
			return
		case alert, open := <-inbox:
			if !open {
				return
			}
			writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := wsjson.Write(writeCtx, conn, alert)
			cancel()
			if err != nil {
				return
			}
			if !alert.ReceivedAt.IsZero() {
				h.delivered.Observe(time.Since(alert.ReceivedAt))
			}
		}
	}
}

func (h *Hub) subscribe(user string) chan engine.Alert {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped || h.clients >= maxClients || len(h.users[user]) >= maxUserClients {
		return nil
	}
	if h.users[user] == nil {
		h.users[user] = make(map[chan engine.Alert]struct{})
	}
	inbox := make(chan engine.Alert, clientCapacity)
	h.users[user][inbox] = struct{}{}
	h.clients++
	return inbox
}

func (h *Hub) unsubscribe(user string, inbox chan engine.Alert) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.users[user][inbox]; ok {
		delete(h.users[user], inbox)
		h.clients--
	}
	if len(h.users[user]) == 0 {
		delete(h.users, user)
	}
}

func (h *Hub) dispatch(alert engine.Alert) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for inbox := range h.users[alert.User] {
		select {
		case inbox <- alert:
		default:
			h.slowDrops.Add(1)
		}
	}
}

func (h *Hub) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stopped = true
	close(h.done)
	for _, recipients := range h.users {
		for inbox := range recipients {
			close(inbox)
		}
	}
	clear(h.users)
	h.clients = 0
}
