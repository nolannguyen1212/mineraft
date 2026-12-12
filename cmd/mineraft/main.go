package main

import (
	"context"
	"os"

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

	if err := srv.Run(context.Background()); err != nil {
		logger.Logger.Error("server stopped", "error", err)
	}
}
