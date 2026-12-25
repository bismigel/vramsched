package driver

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestProcessHelper is invoked as a subprocess by TestProcessDriver.
func TestProcessHelper(t *testing.T) {
	mode := os.Getenv("GO_WANT_PROCESS_HELPER")
	if mode == "" {
		return
	}
	port := os.Getenv("PORT")
	ln, err := net.Listen("tcp", "127.0.0.1:"+port)
	if err != nil {
		os.Exit(2)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGTERM)
	if mode == "ignoreterm" {
		for {
			<-sig
		}
	}
	<-sig
	_ = srv.Close()
	os.Exit(0)
}

func TestProcessDriverLifecycle(t *testing.T) {
	opts := ProcessOptions{
		ID:              "proc-model",
		Command:         []string{os.Args[0], "-test.run=TestProcessHelper"},
		Env:             map[string]string{"GO_WANT_PROCESS_HELPER": "1", "PORT": "${PORT}"},
		VRAMRequiredMB:  8192,
		StartupTimeout:  10 * time.Second,
		ShutdownTimeout: 2 * time.Second,
		HealthPath:      "/health",
		HealthInterval:  20 * time.Millisecond,
	}
	d, err := NewProcessDriver(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	state, _ := d.State(ctx)
	if state != StateUnloaded {
		t.Fatalf("initial state = %s", state)
	}
	endpoint, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if endpoint == "" {
		t.Fatal("empty endpoint")
	}
	resp, err := http.Get(endpoint + "/health")
	if err != nil {
		t.Fatalf("health GET: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d", resp.StatusCode)
	}
	state, _ = d.State(ctx)
	if state != StateActive {
		t.Fatalf("state = %s, want Active", state)
	}
	if err := d.Release(ctx, StateSleepingL1); !errors.Is(err, ErrUnsupportedTarget) {
		t.Fatalf("Release(L1) error = %v, want ErrUnsupportedTarget", err)
	}
	if err := d.Release(ctx, StateUnloaded); err != nil {
		t.Fatalf("Release(Unloaded): %v", err)
	}
	state, _ = d.State(ctx)
	if state != StateUnloaded {
		t.Fatalf("state after release = %s", state)
	}
	// Can acquire again on a fresh port.
	ep2, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	if err := d.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if ep2 == "" {
		t.Fatal("empty second endpoint")
	}
}

func TestProcessDriverStartupTimeoutKillsProcess(t *testing.T) {
	d, err := NewProcessDriver(ProcessOptions{
		ID:              "never-ready",
		Command:         []string{"sleep", "30"},
		StartupTimeout:  120 * time.Millisecond,
		ShutdownTimeout: 200 * time.Millisecond,
		HealthInterval:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = d.Acquire(context.Background())
	if err == nil {
		t.Fatal("expected Acquire failure for never-ready process")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Acquire took too long cleaning up: %v", elapsed)
	}
	state, _ := d.State(context.Background())
	if state != StateUnloaded {
		t.Fatalf("state = %s, want Unloaded", state)
	}
}

func TestProcessDriverSIGKILLFallback(t *testing.T) {
	d, err := NewProcessDriver(ProcessOptions{
		ID:              "ignore-term",
		Command:         []string{os.Args[0], "-test.run=TestProcessHelper"},
		Env:             map[string]string{"GO_WANT_PROCESS_HELPER": "ignoreterm", "PORT": "${PORT}"},
		StartupTimeout:  10 * time.Second,
		ShutdownTimeout: 150 * time.Millisecond,
		HealthInterval:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	start := time.Now()
	if err := d.Release(context.Background(), StateUnloaded); err != nil {
		t.Fatalf("Release: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 100*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("SIGTERM->SIGKILL shutdown elapsed = %v, want ~150ms", elapsed)
	}
	state, _ := d.State(context.Background())
	if state != StateUnloaded {
		t.Fatalf("state = %s", state)
	}
}

func TestNewProcessDriverValidation(t *testing.T) {
	if _, err := NewProcessDriver(ProcessOptions{ID: "x"}); err == nil {
		t.Fatal("expected missing command error")
	}
	if _, err := NewProcessDriver(ProcessOptions{ID: "x", Command: []string{"sh"}, HealthPath: "health"}); err == nil {
		t.Fatal("expected bad health path error")
	}
}

func TestProcessDriverDetectsCrashAndRestarts(t *testing.T) {
	var exitCalls atomic.Int64
	exited := make(chan error, 1)
	d, err := NewProcessDriver(ProcessOptions{
		ID:              "crash-model",
		Command:         []string{os.Args[0], "-test.run=TestProcessHelper"},
		Env:             map[string]string{"GO_WANT_PROCESS_HELPER": "1", "PORT": "${PORT}"},
		StartupTimeout:  10 * time.Second,
		ShutdownTimeout: 2 * time.Second,
		HealthInterval:  20 * time.Millisecond,
		OnExit: func(err error) {
			exitCalls.Add(1)
			select {
			case exited <- err:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	ep1, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	// Kill the child abruptly to simulate a crash.
	d.stateMu.RLock()
	proc := d.cmd.Process
	d.stateMu.RUnlock()
	if err := proc.Kill(); err != nil {
		t.Fatalf("kill child: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		t.Fatal("OnExit not called after crash")
	}
	if exitCalls.Load() != 1 {
		t.Fatalf("OnExit calls = %d, want 1", exitCalls.Load())
	}
	state, _ := d.State(ctx)
	if state != StateUnloaded {
		t.Fatalf("state after crash = %s, want Unloaded", state)
	}
	// Subsequent Acquire must restart cleanly.
	ep2, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire after crash: %v", err)
	}
	if ep2 == "" || ep2 == ep1 {
		// Ports may be reused, so only require a valid endpoint.
		if ep2 == "" {
			t.Fatal("empty endpoint after restart")
		}
	}
	// Intentional release must NOT invoke OnExit.
	before := exitCalls.Load()
	if err := d.Release(ctx, StateUnloaded); err != nil {
		t.Fatalf("Release: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if exitCalls.Load() != before {
		t.Fatalf("OnExit called on intentional release")
	}
}

func TestSlogLineWriter(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	w := NewSlogLineWriter(logger, "m1")
	if _, err := w.Write([]byte("hello\nwor")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("ld\r\n\n")); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, `"line":"hello"`) || !strings.Contains(out, `"line":"world"`) {
		t.Fatalf("output = %s", out)
	}
	if strings.Contains(out, `"line":""`) {
		t.Fatalf("empty lines must not be logged: %s", out)
	}

	// Concurrent writes must be race-free.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = w.Write([]byte("concurrent line\n"))
			}
		}()
	}
	wg.Wait()
}
