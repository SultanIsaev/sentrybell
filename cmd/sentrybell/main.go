package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"sentrybell/internal/app"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := app.Run(ctx, logger); err != nil {
		logger.Error("engine stopped", "error", err)
		os.Exit(1)
	}
}
