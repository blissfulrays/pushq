package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDialAddr(t *testing.T) {
	for in, want := range map[string]string{
		":8080":          "127.0.0.1:8080",
		"0.0.0.0:9000":   "127.0.0.1:9000",
		"[::]:8080":      "127.0.0.1:8080",
		"127.0.0.1:8081": "127.0.0.1:8081",
		"10.0.0.5:8080":  "10.0.0.5:8080",
		"[::1]:8080":     "[::1]:8080",
	} {
		if got := dialAddr(in); got != want {
			t.Errorf("dialAddr(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestResolveListenOrder(t *testing.T) {
	isolateTempDir(t)
	t.Setenv("PUSHQ_LISTEN", "")
	if got := resolveListen(""); got != ":8080" {
		t.Errorf("default = %q", got)
	}
	t.Setenv("PUSHQ_LISTEN", ":7000")
	if got := resolveListen(""); got != ":7000" {
		t.Errorf("env = %q", got)
	}
	writeListenAddr("[::]:9123") // what a running `serve --listen :9123` records
	if got := resolveListen(""); got != "[::]:9123" {
		t.Errorf("recorded = %q", got)
	}
	if got := resolveListen(":1234"); got != ":1234" {
		t.Errorf("flag = %q", got)
	}
}

func TestCheckHealth(t *testing.T) {
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			w.WriteHeader(404)
		}
	}))
	defer ok.Close()
	ctx := context.Background()
	if err := checkHealth(ctx, ok.URL+"/healthz", time.Second); err != nil {
		t.Fatalf("healthy server: %v", err)
	}
	if err := checkHealth(ctx, ok.URL+"/nope", time.Second); err == nil {
		t.Fatal("404 counted as healthy")
	}
	ok.Close()
	if err := checkHealth(ctx, ok.URL+"/healthz", time.Second); err == nil {
		t.Fatal("closed server counted as healthy")
	}
}

// isolateTempDir points os.TempDir (TMPDIR on Unix, TMP/TEMP on Windows) at a
// fresh directory, so tests never see an address file a real server wrote.
func isolateTempDir(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	for _, k := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(k, dir)
	}
}
