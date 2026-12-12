package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"sentrybell/internal/daily"
	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
	"sentrybell/internal/twelvedata"
)

type RuleEngine interface {
	Create(context.Context, string, rules.Rule) (string, error)
	List(context.Context, string) ([]rules.Rule, error)
	Get(context.Context, string, string) (rules.Rule, error)
	Delete(context.Context, string, string) error
	ApplyEval(context.Context, []engine.Tick) error
}

type Backtest interface {
	Run(context.Context, rules.Rule, int) ([]daily.Alert, error)
}

type History interface {
	ListAlerts(context.Context, string, *time.Time) ([]engine.Alert, error)
}

const (
	maxConcurrentBacktests = 24
	maxAdmittedBacktests   = 256
	backtestDeadline       = 12 * time.Second
)

//go:embed openapi.yaml
var openAPI []byte

type Server struct {
	engine   RuleEngine
	store    History
	backtest Backtest
	logger   *slog.Logger
}

func New(rules RuleEngine, store History, backtest Backtest, health, live http.Handler, logger *slog.Logger) http.Handler {
	s := Server{engine: rules, store: store, backtest: backtest, logger: logger}
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", health)
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(openAPI)
	})

	budget := make(chan struct{}, 64)
	mux.Handle("POST /users/{user_id}/rules", limit(budget, http.HandlerFunc(s.create)))
	mux.Handle("GET /users/{user_id}/rules", limit(budget, http.HandlerFunc(s.list)))
	mux.Handle("DELETE /users/{user_id}/rules/{rule_id}", limit(budget, http.HandlerFunc(s.delete)))
	mux.Handle("GET /users/{user_id}/rules/{rule_id}/backtest", limitBacktests(http.HandlerFunc(s.runBacktest)))
	mux.Handle("GET /users/{user_id}/alerts", limit(budget, http.HandlerFunc(s.alerts)))
	if live != nil {
		mux.HandleFunc("GET /users/{user_id}/alerts/live", func(w http.ResponseWriter, r *http.Request) {
			if _, ok := userID(w, r); ok {
				live.ServeHTTP(w, r)
			}
		})
	}
	mux.Handle("POST /eval/ticks", limit(budget, http.HandlerFunc(s.eval)))
	return mux
}

func limit(budget chan struct{}, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case budget <- struct{}{}:
			defer func() { <-budget }()
		default:
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "engine is busy; retry later")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func limitBacktests(next http.Handler) http.Handler {
	active := make(chan struct{}, maxConcurrentBacktests)
	return limit(make(chan struct{}, maxAdmittedBacktests), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), backtestDeadline)
		defer cancel()
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
			next.ServeHTTP(w, r.WithContext(ctx))
		case <-ctx.Done():
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "backtest queue deadline exceeded; retry later")
		}
	}))
}

func (s Server) create(w http.ResponseWriter, r *http.Request) {
	user, ok := userID(w, r)
	if !ok {
		return
	}
	var def rules.Definition
	if err := decode(w, r, 64<<10, &def); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	rule, err := rules.Compile(def)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id, err := s.engine.Create(r.Context(), user, rule)
	if err != nil {
		s.respondError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"rule_id": id})
}

func (s Server) list(w http.ResponseWriter, r *http.Request) {
	user, ok := userID(w, r)
	if !ok {
		return
	}
	rules, err := s.engine.List(r.Context(), user)
	if err != nil {
		s.respondError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": rules})
}

func (s Server) delete(w http.ResponseWriter, r *http.Request) {
	user, ok := userID(w, r)
	if !ok {
		return
	}
	if err := s.engine.Delete(r.Context(), user, r.PathValue("rule_id")); err != nil {
		s.respondError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) runBacktest(w http.ResponseWriter, r *http.Request) {
	user, ok := userID(w, r)
	if !ok {
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid backtest query parameters")
		return
	}
	days := daily.DefaultDays
	if input, exists := query["days"]; exists {
		if len(input) != 1 {
			writeError(w, http.StatusBadRequest, "provide days once")
			return
		}
		days, err = strconv.Atoi(input[0])
		if err != nil || days < 1 || days > daily.MaxDays {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("days must be an integer between 1 and %d trading days", daily.MaxDays))
			return
		}
	}
	ctx := r.Context()
	rule, err := s.engine.Get(ctx, user, r.PathValue("rule_id"))
	if err != nil {
		s.respondError(w, r, err)
		return
	}
	alerts, err := s.backtest.Run(ctx, rule, days)
	if err != nil {
		s.respondError(w, r, err)
		return
	}
	if alerts == nil {
		alerts = []daily.Alert{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"alerts": alerts})
}

func (s Server) alerts(w http.ResponseWriter, r *http.Request) {
	user, ok := userID(w, r)
	if !ok {
		return
	}
	var since *time.Time
	if raw := r.URL.Query().Get("since"); raw != "" {
		value, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "since must be an RFC 3339 timestamp")
			return
		}
		since = &value
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	alerts, err := s.store.ListAlerts(ctx, user, since)
	if err != nil {
		s.respondError(w, r, err)
		return
	}
	type listedAlert struct {
		engine.Alert
		DetectedAt string `json:"detected_at"`
	}
	result := make([]listedAlert, 0, len(alerts))
	for _, alert := range alerts {
		// PostgreSQL stores six fractional digits. Keep all six so Python
		// 3.8–3.10 evaluators can parse the RFC 3339 timestamp reliably.
		result = append(result, listedAlert{
			Alert: alert, DetectedAt: alert.DetectedAt.UTC().Format("2006-01-02T15:04:05.000000Z"),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"alerts": result})
}

func (s Server) eval(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Ticks []struct {
			Symbol    string   `json:"symbol"`
			Price     *float64 `json:"price"`
			Timestamp string   `json:"timestamp"`
		} `json:"ticks"`
	}
	if err := decode(w, r, 256<<10, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(body.Ticks) == 0 || len(body.Ticks) > engine.MaxBatch {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("ticks must contain 1 to %d observations", engine.MaxBatch))
		return
	}
	ticks := make([]engine.Tick, 0, len(body.Ticks))
	for i, input := range body.Ticks {
		symbol, err := rules.Symbol(input.Symbol)
		if err != nil || !strings.HasPrefix(symbol, rules.EvalPrefix) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("ticks[%d].symbol must be a valid EVAL: symbol", i))
			return
		}
		if input.Price == nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("ticks[%d].price must be a JSON number", i))
			return
		}
		ts, err := time.Parse(time.RFC3339Nano, input.Timestamp)
		if err != nil || ts.IsZero() {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("ticks[%d].timestamp must be an RFC 3339 timestamp", i))
			return
		}
		ticks = append(ticks, engine.Tick{Symbol: symbol, Price: *input.Price, Time: ts})
	}
	if err := s.engine.ApplyEval(r.Context(), ticks); err != nil {
		s.respondError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"accepted": len(ticks)})
}

func decode(w http.ResponseWriter, r *http.Request, maxBytes int64, into any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return fmt.Errorf("invalid JSON request: %w", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("send exactly one JSON object within the request size limit")
	}
	return nil
}

func userID(w http.ResponseWriter, r *http.Request) (string, bool) {
	user := r.PathValue("user_id")
	if len(user) == 0 || len(user) > 160 || strings.ContainsAny(user, "/\\") ||
		strings.ContainsFunc(user, unicode.IsControl) || strings.TrimSpace(user) != user {
		writeError(w, http.StatusBadRequest, "user_id must be 1 to 160 bytes with no slashes, controls or surrounding whitespace")
		return "", false
	}
	return user, true
}

func (s Server) respondError(w http.ResponseWriter, r *http.Request, err error) {
	var input engine.InputError
	var rate twelvedata.RateLimitError
	switch {
	case errors.As(err, &input), errors.Is(err, engine.ErrHistoryWindow):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, engine.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.As(err, &rate):
		until := time.Until(rate.RetryAt).Round(time.Second)
		w.Header().Set("Retry-After", strconv.FormatInt(max(int64(until/time.Second), 1), 10))
		writeError(w, http.StatusServiceUnavailable, rate.Error())
	case errors.Is(err, twelvedata.ErrDisabled):
		writeError(w, http.StatusServiceUnavailable, twelvedata.ErrDisabled.Error())
	case errors.Is(err, engine.ErrBusy), errors.Is(err, engine.ErrUnavailable), errors.Is(err, twelvedata.ErrBusy):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, engine.ErrCapacity):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		s.logger.Error("request failed", "route", r.Pattern, "error", err)
		writeError(w, http.StatusServiceUnavailable, "request could not be completed")
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
