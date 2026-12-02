package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"factorypool/internal/app"
	"factorypool/internal/config"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load(os.Getenv)
	if err == nil {
		var service *app.App
		service, err = app.New(cfg, slog.Default())
		if err == nil {
			err = service.Run(ctx)
		}
	}
	if err != nil {
		slog.Error("factory-pool failed", "error", err)
		os.Exit(1)
	}
}
