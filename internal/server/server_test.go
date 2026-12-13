package server

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/config"
	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/observe"
)

func TestMain(m *testing.M) {
	logger.Init()

	os.Exit(m.Run())
}

func freeAddr(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	return addr
}

func waitForPort(t *testing.T, addr string, open bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			_ = conn.Close()
		}

		if (err == nil) == open {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("port %s did not become open=%v in time", addr, open)
}

func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	addr := freeAddr(t)

	srv, err := server(t, addr)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan error, 1)

	go func() {
		done <- srv.Run(ctx)
	}()

	waitForPort(t, addr, true)

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil after a clean stop", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after the context was cancelled")
	}

	waitForPort(t, addr, false)
}

func server(t *testing.T, addr string) (*Server, error) {
	t.Helper()

	return serverWithDebug(t, addr, "")
}

func serverWithDebug(t *testing.T, addr, debugAddr string) (*Server, error) {
	t.Helper()

	return New(config.Config{
		ID:                "a",
		Addr:              addr,
		DebugAddr:         debugAddr,
		DataDir:           t.TempDir(),
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 10 * time.Millisecond,
		RPCTimeout:        50 * time.Millisecond,
	})
}

func TestDebugEndpointReportsTheRunningNode(t *testing.T) {
	addr := freeAddr(t)
	debugAddr := freeAddr(t)

	srv, err := serverWithDebug(t, addr, debugAddr)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan error, 1)

	go func() {
		done <- srv.Run(ctx)
	}()

	waitForPort(t, debugAddr, true)

	resp, err := http.Get("http://" + debugAddr + "/debug")
	if err != nil {
		t.Fatalf("get debug: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	var report observe.Report
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if report.ID != "a" {
		t.Fatalf("id = %q, want %q", report.ID, "a")
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil after a clean stop", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after the context was cancelled")
	}

	waitForPort(t, debugAddr, false)
}

func TestDebugEndpointAddsAPeerAndShowsRoleChanges(t *testing.T) {
	addr := freeAddr(t)
	debugAddr := freeAddr(t)

	srv, err := serverWithDebug(t, addr, debugAddr)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan struct{})

	go func() {
		_ = srv.Run(ctx)

		close(done)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForPort(t, debugAddr, true)

	resp, err := http.Post("http://"+debugAddr+"/peers", "application/json", strings.NewReader(`{"id":"b","addr":"127.0.0.1:1"}`))
	if err != nil {
		t.Fatalf("post peer: %v", err)
	}
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		report := fetchReport(t, debugAddr)

		if slices.Contains(report.Peers, "b") {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("the added peer never showed up in the report")
}

func fetchReport(t *testing.T, debugAddr string) observe.Report {
	t.Helper()

	resp, err := http.Get("http://" + debugAddr + "/debug")
	if err != nil {
		t.Fatalf("get debug: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	var report observe.Report
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		t.Fatalf("decode: %v", err)
	}

	return report
}

func TestRoleChangesAreReportedByTheNode(t *testing.T) {
	addr := freeAddr(t)
	debugAddr := freeAddr(t)

	srv, err := serverWithDebug(t, addr, debugAddr)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan struct{})

	go func() {
		_ = srv.Run(ctx)

		close(done)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForPort(t, debugAddr, true)

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		kinds := map[string]bool{}

		for _, message := range fetchReport(t, debugAddr).Messages {
			if message.From == "a" {
				kinds[message.Kind] = true
			}
		}

		if kinds[observe.KindBecameCandidate] && kinds[observe.KindBecameLeader] {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("the node never reported becoming a candidate and then a leader")
}
