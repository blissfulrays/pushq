package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blissfulrays/pushq/internal/config"
)

// During shutdown the API must keep answering until in-flight deliveries
// have drained. A rolling deploy keeps routing requests to the old instance
// until its process exits, so closing the listener first meant 502s.
func TestShutdownKeepsServingWhileDraining(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())

	// A receiver that holds the delivery open until released.
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var started atomic.Bool
	rx := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started.Store(true)
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	defer rx.Close()
	defer unblock() // runs first, so a failed assertion can't hang rx.Close

	cfg := config.Default()
	cfg.DB = "sqlite::memory:"
	cfg.Listen = "127.0.0.1:0"
	cfg.Log.Level = "error"
	cfg.Dispatcher.ReconcileInterval = 100 * time.Millisecond
	cfg.Dispatcher.DrainTimeout = 10 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runServe(ctx, cfg, true) }()

	base := waitForServer(t)
	do := func(method, path, body string) int {
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	if s := do("PUT", "/v1/queues/q", `{"target":{"base_url":"`+rx.URL+`"}}`); s != 200 && s != 201 {
		t.Fatalf("upsert queue: %d", s)
	}
	if s := do("POST", "/v1/queues/q/tasks", `{"path":"/slow"}`); s != 201 {
		t.Fatalf("create task: %d", s)
	}
	waitFor(t, "delivery to start", started.Load)

	cancel() // SIGTERM equivalent: shutdown begins with a delivery in flight

	waitFor(t, "readyz to report draining", func() bool { return do("GET", "/readyz", "") == 503 })
	// The API still works while the delivery drains.
	if s := do("GET", "/healthz", ""); s != 200 {
		t.Fatalf("healthz during drain: %d", s)
	}
	if s := do("POST", "/v1/queues/q/tasks", `{"path":"/later","delay_seconds":3600}`); s != 201 {
		t.Fatalf("create task during drain: %d", s)
	}
	select {
	case err := <-done:
		t.Fatalf("server exited before the delivery drained: %v", err)
	default:
	}

	unblock() // the delivery finishes; shutdown completes
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runServe: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("server did not exit after the drain")
	}
	if _, err := http.Get(base + "/healthz"); err == nil {
		t.Fatal("API still answering after shutdown")
	}
}

func waitForServer(t *testing.T) string {
	t.Helper()
	var base string
	waitFor(t, "server to start", func() bool {
		b, err := os.ReadFile(listenAddrFile())
		if err != nil {
			return false
		}
		base = "http://" + strings.TrimSpace(string(b))
		resp, err := http.Get(base + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
	return base
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
