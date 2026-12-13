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

	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/monitor"
	"github.com/nolannguyen1212/mineraft/internal/ui"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8090", "address the web page listens on")
	nodes := flag.String("nodes", os.Getenv("NODES"), "nodes to watch as id=http://host:port, comma separated")
	socket := flag.String("docker-socket", "/var/run/docker.sock", "docker socket used to stop and start nodes, empty to turn that off")
	travel := flag.Duration("travel", 400*time.Millisecond, "how long a dot takes to fly between two nodes")
	poll := flag.Duration("poll", 100*time.Millisecond, "how often each node is asked for its state")
	flag.Parse()

	logger.Init()

	targets, err := monitor.ParseTargets(*nodes)
	if err != nil {
		logger.Logger.Error("invalid nodes", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	m := monitor.New(targets, controller(ctx, *socket))

	go m.Run(ctx, *poll)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           ui.Handler(m, *travel),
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

	logger.Logger.Info("cluster ui started", "addr", *addr, "nodes", len(targets))

	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func controller(ctx context.Context, socket string) monitor.Controller {
	if socket == "" {
		return nil
	}

	if _, err := os.Stat(socket); err != nil {
		logger.Logger.Info("docker socket not found, nodes cannot be stopped from the page", "socket", socket)
		return nil
	}

	docker := monitor.NewDockerSocket(socket)

	hostname, err := os.Hostname()
	if err == nil {
		err = docker.DetectProject(ctx, hostname)
	}

	if err != nil {
		logger.Logger.Warn("could not find the compose project of this container", "error", err)
	}

	return docker
}
