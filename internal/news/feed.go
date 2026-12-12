package news

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"sentrybell/internal/engine"
	"sentrybell/internal/twelvedata"
)

const pollInterval = 20 * time.Second

type Source interface {
	Recent(context.Context, engine.NewsTarget) ([]engine.NewsItem, error)
}

type Consumer interface {
	NewsTargets(context.Context) ([]engine.NewsTarget, error)
	ApplyNews(context.Context, string, engine.NewsItem) error
}

type Feed struct {
	Source Source
	Logger *slog.Logger

	polls    atomic.Uint64
	articles atomic.Uint64
	failures atomic.Uint64
}

type Stats struct {
	Polls    uint64 `json:"polled_symbols"`
	Articles uint64 `json:"articles_seen"`
	Failures uint64 `json:"poll_failures"`
}

func (f *Feed) Stats() Stats {
	return Stats{Polls: f.polls.Load(), Articles: f.articles.Load(), Failures: f.failures.Load()}
}

func (f *Feed) Run(ctx context.Context, consumer Consumer) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		f.poll(ctx, consumer)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (f *Feed) poll(ctx context.Context, consumer Consumer) {
	targets, err := consumer.NewsTargets(ctx)
	if err != nil {
		if ctx.Err() == nil {
			f.failures.Add(1)
			f.Logger.Warn("could not load news subscriptions", "error", err)
		}
		return
	}
	var failures int
	var firstErr error
	for _, target := range targets {
		if ctx.Err() != nil {
			break
		}
		f.polls.Add(1)
		queryCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
		items, fetchErr := f.Source.Recent(queryCtx, target)
		cancel()
		f.articles.Add(uint64(len(items)))
		var applyErr error
		for _, item := range items {
			if applyErr = consumer.ApplyNews(ctx, target.Symbol, item); applyErr != nil {
				break
			}
		}
		if err := errors.Join(fetchErr, applyErr); err != nil {
			failures++
			if firstErr == nil {
				firstErr = err
			}
			var limited twelvedata.RateLimitError
			if errors.As(fetchErr, &limited) || errors.Is(applyErr, engine.ErrUnavailable) ||
				errors.Is(applyErr, engine.ErrCommitUnknown) {
				break
			}
		}
	}
	f.failures.Add(uint64(failures))
	if failures > 0 && ctx.Err() == nil {
		f.Logger.Warn("news polling incomplete", "failed_symbols", failures, "error", firstErr)
	}
}
