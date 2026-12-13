package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/cluster"
	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/raft"
	"github.com/nolannguyen1212/mineraft/internal/ui"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8090", "address the web page listens on")
	size := flag.Int("nodes", 3, "number of nodes to start with")
	flag.Parse()

	logger.Init()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr: *addr,
		Handler: ui.Handler(cluster.New(ctx, *size, raft.Config{
			ElectionTimeout:   3 * time.Second,
			HeartbeatInterval: time.Second,
		}, 300*time.Millisecond)),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Logger.Error("shutdown", "error", err)
		}
	}()

	logger.Logger.Info("cluster ui started", "addr", *addr, "nodes", *size)

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
