package driver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestSleepHTTPDriverLifecycleAndLevel2Reload(t *testing.T) {
	var mu sync.Mutex
	sleeping := false
	var calls []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, r.Method+" "+r.URL.RequestURI())
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/is_sleeping":
			_ = json.NewEncoder(w).Encode(map[string]bool{"is_sleeping": sleeping})
		case r.Method == http.MethodPost && r.URL.Path == "/sleep":
			switch r.URL.Query().Get("level") {
			case "1", "2":
			default:
				http.Error(w, "bad level", http.StatusBadRequest)
				return
			}
			sleeping = true
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/wake_up":
			sleeping = false
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/collective_rpc":
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			if payload["method"] != "reload_weights" {
				http.Error(w, "bad method", http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/reset_prefix_cache":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/health":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d, err := NewSleepHTTPDriver(SleepHTTPOptions{
		ID:                "vllm-a",
		Endpoint:          srv.URL,
		VRAMRequiredMB:    16384,
		HostRAMRequiredMB: 16384,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	state, err := d.State(ctx)
	if err != nil || state != StateActive {
		t.Fatalf("initial State = %s, %v", state, err)
	}

	if err := d.Release(ctx, StateSleepingL1); err != nil {
		t.Fatalf("Release L1: %v", err)
	}
	state, _ = d.State(ctx)
	if state != StateSleepingL1 {
		t.Fatalf("state after L1 = %s", state)
	}

	// Wake from L1 must NOT reload weights.
	calls = nil
	if _, err := d.Acquire(ctx); err != nil {
		t.Fatalf("Acquire from L1: %v", err)
	}
	mu.Lock()
	for _, c := range calls {
		if c == "POST /collective_rpc" || c == "POST /reset_prefix_cache" {
			t.Fatalf("unexpected reload call when waking from L1: %v", calls)
		}
	}
	mu.Unlock()

	if err := d.Release(ctx, StateSleepingL2); err != nil {
		t.Fatalf("Release L2: %v", err)
	}
	state, _ = d.State(ctx)
	if state != StateSleepingL2 {
		t.Fatalf("state after L2 = %s", state)
	}

	// Wake from L2 must follow wake_up -> reload_weights -> reset_prefix_cache.
	mu.Lock()
	calls = nil
	mu.Unlock()
	ep, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire from L2: %v", err)
	}
	if ep != srv.URL {
		t.Fatalf("endpoint = %q", ep)
	}
	mu.Lock()
	defer mu.Unlock()
	// L2 wake: wake_up -> reload_weights -> reset_prefix_cache -> health.
	want := []string{
		"POST /wake_up",
		"POST /collective_rpc",
		"POST /reset_prefix_cache",
		"GET /health",
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("call[%d] = %q, want %q (all %v)", i, calls[i], want[i], calls)
		}
	}
}

func TestSleepHTTPDriverUnknownSleepLevelReloadsByDefault(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/is_sleeping":
			_ = json.NewEncoder(w).Encode(map[string]bool{"is_sleeping": true})
		case "/wake_up", "/collective_rpc", "/reset_prefix_cache", "/health":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	d, err := NewSleepHTTPDriver(SleepHTTPOptions{ID: "v", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if d.client.Timeout != 0 {
		t.Fatalf("client timeout = %v, want 0 (obey ctx)", d.client.Timeout)
	}
	if _, err := d.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	joined := strings.Join(calls, ",")
	for _, want := range []string{"GET /is_sleeping", "POST /wake_up", "POST /collective_rpc", "POST /reset_prefix_cache", "GET /health"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("calls %v missing %s", calls, want)
		}
	}
}

func TestSleepHTTPDriverUnknownSleepLevelNoReloadWhenDisabled(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/is_sleeping":
			_ = json.NewEncoder(w).Encode(map[string]bool{"is_sleeping": true})
		case "/wake_up", "/health":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	f := false
	d, err := NewSleepHTTPDriver(SleepHTTPOptions{ID: "v", Endpoint: srv.URL, ReloadOnUnknownSleep: &f})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, c := range calls {
		if c == "POST /collective_rpc" || c == "POST /reset_prefix_cache" {
			t.Fatalf("unexpected reload when ReloadOnUnknownSleep=false: %v", calls)
		}
	}
}

func TestSleepHTTPDriverUnloadedMapsToLevel2(t *testing.T) {
	var gotLevel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/is_sleeping" {
			_ = json.NewEncoder(w).Encode(map[string]bool{"is_sleeping": true})
			return
		}
		if r.URL.Path == "/sleep" {
			gotLevel = r.URL.Query().Get("level")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	d, err := NewSleepHTTPDriver(SleepHTTPOptions{ID: "v", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Release(context.Background(), StateUnloaded); err != nil {
		t.Fatal(err)
	}
	if gotLevel != "2" {
		t.Fatalf("sleep level = %q, want 2", gotLevel)
	}
}

func TestSleepHTTPDriverErrorsAndValidation(t *testing.T) {
	if _, err := NewSleepHTTPDriver(SleepHTTPOptions{ID: "x", Endpoint: "ftp://nope"}); err == nil {
		t.Fatal("expected invalid endpoint error")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()
	d, err := NewSleepHTTPDriver(SleepHTTPOptions{ID: "x", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.State(context.Background()); err == nil {
		t.Fatal("expected State error on 500")
	}
	if err := d.Release(context.Background(), StateSleepingL1); err == nil {
		t.Fatal("expected Release error on 500")
	}
	if err := d.Release(context.Background(), StateActive); !errors.Is(err, ErrUnsupportedTarget) {
		t.Fatalf("expected ErrUnsupportedTarget, got %v", err)
	}
}

func TestPinnedDriver(t *testing.T) {
	d, err := NewPinnedDriver(PinnedOptions{ID: "whisper", Endpoint: "http://127.0.0.1:9000/", VRAMRequiredMB: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if !d.IsPinned() {
		t.Fatal("pinned must be true")
	}
	state, err := d.State(context.Background())
	if err != nil || state != StateActive {
		t.Fatalf("state = %s, %v", state, err)
	}
	endpoint, err := d.Acquire(context.Background())
	if err != nil || endpoint != "http://127.0.0.1:9000" {
		t.Fatalf("endpoint = %q, %v", endpoint, err)
	}
	if err := d.Release(context.Background(), StateUnloaded); err != nil {
		t.Fatalf("pinned release must be no-op: %v", err)
	}
	if d.SupportsState(StateUnloaded) {
		t.Fatal("pinned driver must not support eviction")
	}
	if _, err := NewPinnedDriver(PinnedOptions{ID: "x", Endpoint: "nope"}); err == nil {
		t.Fatal("expected invalid endpoint error")
	}
}
