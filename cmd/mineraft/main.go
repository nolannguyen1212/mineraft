package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/nolannguyen1212/mineraft/internal/config"
	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/server"
)

func main() {
	logger.Init()

	srv, err := server.New(config.Load())
	if err != nil {
		logger.Logger.Error("failed to create server", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := srv.Run(ctx); err != nil {
		logger.Logger.Error("server stopped", "error", err)
	}
}
