package dispatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blissfulrays/pushq/internal/metrics"
	"github.com/blissfulrays/pushq/internal/store"
)

// slowCleanupStore blocks every CleanupTerminal call until its context ends.
type slowCleanupStore struct {
	store.Store
	calls   atomic.Int64
	started chan struct{}
}

func (s *slowCleanupStore) CleanupTerminal(ctx context.Context, _ time.Time, _, _, _ time.Duration, _ int) (int64, error) {
	if s.calls.Add(1) == 1 {
		close(s.started)
	}
	<-ctx.Done()
	return 0, ctx.Err()
}

// A slow cleanup must not hold up deliveries, must not overlap itself, and
// must not outlive the dispatcher.
func TestSlowCleanupDoesNotStallDispatch(t *testing.T) {
	ctx := context.Background()
	s, _, _ := newTestStore(t)
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()

	ss := &slowCleanupStore{Store: s, started: make(chan struct{})}
	d := New(ss, Options{CleanupInterval: 20 * time.Millisecond}, quietLog(), metrics.New())
	d.Start(ctx)
	stopped := false
	defer func() {
		if !stopped {
			d.Stop()
		}
	}()

	select {
	case <-ss.started:
	case <-time.After(3 * time.Second):
		t.Fatal("cleanup never started")
	}
	for _, id := range []string{"a", "b", "c"} {
		if _, err := s.CreateTask(ctx, store.NewTask{Queue: "q", ID: id, URL: srv.URL}, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for hits.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := hits.Load(); n != 3 {
		t.Fatalf("delivered %d tasks while cleanup was running, want 3", n)
	}
	if n := ss.calls.Load(); n != 1 {
		t.Errorf("CleanupTerminal calls = %d, want 1 (passes overlapped)", n)
	}

	done := make(chan struct{})
	go func() { d.Stop(); close(done) }()
	select {
	case <-done:
		stopped = true
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not cancel the running cleanup")
	}
}
