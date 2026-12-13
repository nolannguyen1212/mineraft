package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/docker"
	"github.com/nolannguyen1212/mineraft/internal/logger"
)

const (
	cleanupTimeout = 15 * time.Second
	nodePrefix     = "raft"
)

func main() {
	nodes := flag.Int("nodes", 3, "number of nodes to start")
	socket := flag.String("docker-socket", "/var/run/docker.sock", "docker socket used to start and remove the nodes")
	election := flag.Duration("election-timeout", 0, "election timeout of the nodes, 0 keeps the default of the node")
	heartbeat := flag.Duration("heartbeat", 0, "heartbeat interval of the nodes, 0 keeps the default of the node")
	rpcTimeout := flag.Duration("rpc-timeout", 0, "timeout of one call between nodes, 0 keeps the default of the node")
	flag.Parse()

	logger.Init()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	engine := docker.NewSocket(*socket, docker.NodeSettings{
		ElectionTimeout:   *election,
		HeartbeatInterval: *heartbeat,
		RPCTimeout:        *rpcTimeout,
	})

	if err := run(ctx, engine, *nodes); err != nil {
		logger.Logger.Error("cluster stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, engine *docker.Engine, count int) error {
	hostname, err := os.Hostname()
	if err != nil {
		return err
	}

	if err := engine.Prepare(ctx, hostname); err != nil {
		return err
	}

	if err := engine.Cleanup(ctx); err != nil {
		return err
	}

	defer cleanup(engine)

	peers, err := docker.Spawn(ctx, engine, nodePrefix, count)
	if err != nil {
		return err
	}

	ids := make([]string, 0, len(peers))
	for _, peer := range peers {
		ids = append(ids, peer.ID)
	}

	logger.Logger.Info("cluster started", "nodes", ids)

	<-ctx.Done()

	logger.Logger.Info("cluster stopping")

	return nil
}

func cleanup(engine *docker.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()

	if err := engine.Cleanup(ctx); err != nil {
		logger.Logger.Error("remove the nodes", "error", err)
	}
}
