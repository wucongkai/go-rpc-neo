package lifecycle

import (
	"errors"
	"sync"
	"testing"
	"time"

	"go-rpc-neo/pkg/model"
)

type stubRegistry struct {
	mu           sync.Mutex
	events       *[]string
	unregErr     error
	unregistered int
	destroyed    bool
}

func (r *stubRegistry) UnRegister(_ *model.ServiceMetaInfo) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	*r.events = append(*r.events, "deregister")
	r.unregistered++
	return r.unregErr
}

func (r *stubRegistry) Destroy() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	*r.events = append(*r.events, "registry_destroy")
	r.destroyed = true
	return nil
}

type stubServer struct {
	mu      sync.Mutex
	events  *[]string
	drained bool
	stopped bool
}

func (s *stubServer) BeginDraining() {
	s.mu.Lock()
	defer s.mu.Unlock()
	*s.events = append(*s.events, "begin_draining")
}

func (s *stubServer) AwaitInFlightRequests(_ time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	*s.events = append(*s.events, "await_inflight")
	return s.drained
}

func (s *stubServer) InFlightRequestCount() int64 { return 0 }

func (s *stubServer) Stop(_ time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	*s.events = append(*s.events, "server_stop")
	s.stopped = true
	return true
}

type stubWatcher struct {
	events *[]string
}

func (w *stubWatcher) Stop() {
	*w.events = append(*w.events, "watcher_stop")
}

func TestFourPhaseGracefulShutdownOrderAndErrorResilience(t *testing.T) {
	var events []string
	mgr := NewProviderShutdownManager()
	mgr.sleepFn = func(d time.Duration) {
		events = append(events, "quiet_period")
	}

	reg := &stubRegistry{events: &events, unregErr: errors.New("mock deregister err")}
	srv := &stubServer{events: &events, drained: true}
	mgr.SetRegistry(reg)
	mgr.SetServer(srv)
	mgr.SetConfigWatcher(&stubWatcher{events: &events})
	mgr.TrackRegisteredService(&model.ServiceMetaInfo{
		ServiceName: "svc", ServiceVersion: "1.0", ServiceHost: "127.0.0.1", ServicePort: 8087,
	})

	report := mgr.ShutdownWithTimeouts(10*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond)
	if mgr.Phase() != PhaseTerminated {
		t.Fatalf("expected TERMINATED phase, got %s", mgr.Phase())
	}
	// 即使阶段 1 注销失败，阶段 4 仍必须释放资源
	if !srv.stopped || !reg.destroyed {
		t.Fatalf("stage 4 resources must be closed even on earlier errors")
	}
	if len(report.Errors) != 1 {
		t.Fatalf("expected 1 error recorded, got %v", report.Errors)
	}

	expected := []string{"watcher_stop", "deregister", "quiet_period", "begin_draining", "await_inflight", "server_stop", "registry_destroy"}
	if len(events) != len(expected) {
		t.Fatalf("event order mismatch: got=%v want=%v", events, expected)
	}
	for i := range expected {
		if events[i] != expected[i] {
			t.Fatalf("step %d mismatch: got=%s want=%s", i, events[i], expected[i])
		}
	}
}

func TestInFlightRequestTrackerConcurrency(t *testing.T) {
	tracker := NewInFlightRequestTracker()
	if !tracker.TryAcquire() {
		t.Fatalf("expected acquire to succeed")
	}
	go func() {
		time.Sleep(30 * time.Millisecond)
		tracker.Release()
	}()
	tracker.StopAcceptingRequests()
	if tracker.TryAcquire() {
		t.Fatalf("must reject new requests once draining")
	}
	if !tracker.AwaitDrained(500 * time.Millisecond) {
		t.Fatalf("expected in-flight requests to drain")
	}
}
