package app

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"
	"time"

	"sentrybell/internal/api"
	"sentrybell/internal/daily"
	"sentrybell/internal/delivery"
	"sentrybell/internal/engine"
	"sentrybell/internal/feed"
	"sentrybell/internal/news"
	"sentrybell/internal/postgres"
	"sentrybell/internal/twelvedata"
	"sentrybell/internal/webui"
)

func Run(ctx context.Context, logger *slog.Logger) error {
	dsn := os.Getenv("SENTRYBELL_DATABASE_URL")
	if dsn == "" {
		return errors.New("SENTRYBELL_DATABASE_URL is required")
	}
	addr := os.Getenv("SENTRYBELL_HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	wsURL := os.Getenv("TWELVE_DATA_WS_URL")
	key := os.Getenv("TWELVE_DATA_API_KEY")
	enableFeed := wsURL != "" || key != ""
	if wsURL == "" {
		wsURL = feed.DefaultURL
	}
	u, err := url.Parse(wsURL)
	if err != nil || u.Host == "" || (u.Scheme != "wss" && u.Scheme != "ws") {
		return errors.New("TWELVE_DATA_WS_URL must be a ws or wss endpoint")
	}
	if key != "" && u.Scheme != "wss" {
		return errors.New("TWELVE_DATA_API_KEY requires a wss endpoint")
	}

	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	store, err := postgres.Open(startup, dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	hub := delivery.New()
	rest := twelvedata.New(key)
	e, err := engine.New(startup, store, hub, rest)
	cancel()
	if err != nil {
		return err
	}

	hubCtx, stopHub := context.WithCancel(context.Background())
	hubDone := make(chan struct{})
	go func() {
		defer close(hubDone)
		hub.Run(hubCtx)
	}()
	defer func() {
		e.Close()
		stopHub()
		<-hubDone
	}()
	market := &feed.Feed{URL: wsURL, APIKey: key, Logger: logger}
	var ready atomic.Bool
	ready.Store(true)
	provider := daily.NewProvider(daily.NewSnapshots(rest, store))
	backtest := daily.New(provider)
	refresh := daily.NewRefresher(e, provider, store, logger)
	newsFeed := &news.Feed{Source: news.NewProvider(rest), Logger: logger}
	handler := api.New(e, store, backtest, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ready": ready.Load(), "feed_enabled": enableFeed, "feed": market.Stats(),
			"news_enabled": key != "", "news": newsFeed.Stats(), "engine": e.Stats(), "delivery": hub.Stats(),
			"daily_refresh": refresh.Stats(), "rest": rest.Stats(),
		})
	}), hub, logger)
	server := &http.Server{
		Addr: addr, Handler: webui.Mount(handler), ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second,
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.ListenAndServe() }()

	feedCtx, stopFeed := context.WithCancel(ctx)
	defer stopFeed()
	feedDone := make(chan struct{})
	go func() {
		defer close(feedDone)
		if enableFeed {
			market.Run(feedCtx, e)
		}
	}()
	newsDone := make(chan struct{})
	go func() {
		defer close(newsDone)
		if key != "" {
			newsFeed.Run(twelvedata.Background(feedCtx), e)
		}
	}()
	refreshDone := make(chan struct{})
	go func() {
		defer close(refreshDone)
		if key != "" {
			refresh.Run(feedCtx)
		}
	}()
	logger.Info("engine ready", "addr", addr, "feed_enabled", enableFeed, "news_enabled", key != "")
	select {
	case <-ctx.Done():
	case <-e.Failed():
		err = e.Failure()
	case err = <-serverDone:
	}
	ready.Store(false)
	stopFeed()

	grace, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	if shutdownErr := server.Shutdown(grace); shutdownErr != nil {
		err = errors.Join(err, shutdownErr, server.Close())
	}
	// The feed's database operations have a deadline shorter than grace.
	<-feedDone
	<-newsDone
	<-refreshDone
	return err
}
