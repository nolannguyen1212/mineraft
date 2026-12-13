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

const (
	cleanupTimeout = 15 * time.Second
	nodePrefix     = "raft"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8090", "address the web page listens on")
	nodes := flag.Int("nodes", 3, "number of nodes to start")
	socket := flag.String("docker-socket", "/var/run/docker.sock", "docker socket used to start, stop and add the nodes")
	election := flag.Duration("election-timeout", 3*time.Second, "election timeout of the nodes")
	heartbeat := flag.Duration("heartbeat", time.Second, "heartbeat interval of the nodes")
	rpcTimeout := flag.Duration("rpc-timeout", 500*time.Millisecond, "timeout of one call between nodes")
	travel := flag.Duration("travel", 400*time.Millisecond, "how long a dot takes to fly between two nodes")
	poll := flag.Duration("poll", 100*time.Millisecond, "how often each node is asked for its state")
	flag.Parse()

	logger.Init()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	docker := monitor.NewDockerSocket(*socket, monitor.NodeSettings{
		ElectionTimeout:   *election,
		HeartbeatInterval: *heartbeat,
		RPCTimeout:        *rpcTimeout,
	})

	m, err := start(ctx, docker, *nodes)
	if err != nil {
		logger.Logger.Error("could not start the nodes", "error", err)
		cleanup(docker)
		os.Exit(1)
	}

	go m.Run(ctx, *poll)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           ui.Handler(m, *travel),
		ReadHeaderTimeout: 5 * time.Second,
	}

	shutdownDone := make(chan struct{})

	go func() {
		defer close(shutdownDone)

		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Logger.Error("shutdown", "error", err)
		}

		cleanup(docker)
	}()

	logger.Logger.Info("cluster ui started", "addr", *addr, "nodes", *nodes)

	err = srv.ListenAndServe()

	stop()
	<-shutdownDone

	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func start(ctx context.Context, docker *monitor.Docker, count int) (*monitor.Monitor, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return nil, err
	}

	if err := docker.Prepare(ctx, hostname); err != nil {
		return nil, err
	}

	if err := docker.Cleanup(ctx); err != nil {
		return nil, err
	}

	targets, err := monitor.Spawn(ctx, docker, nodePrefix, count)
	if err != nil {
		return nil, err
	}

	return monitor.New(targets, docker), nil
}

func cleanup(docker *monitor.Docker) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()

	if err := docker.Cleanup(ctx); err != nil {
		logger.Logger.Error("remove the nodes", "error", err)
	}
}
