package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// MockOptions configures a MockDriver and its in-process HTTP server.
type MockOptions struct {
	WakeDelay         time.Duration
	SleepDelay        time.Duration
	StreamTokenDelay  time.Duration
	VRAMRequiredMB    int64
	HostRAMRequiredMB int64
}

// MockDriver simulates an inference engine lifecycle and serves a small mock
// OpenAI-compatible API, including SSE chat streaming.
type MockDriver struct {
	id       string
	endpoint string
	opts     MockOptions

	// opMu serializes lifecycle transitions. stateMu guards only the state
	// field so State remains responsive during wake/sleep delays.
	opMu    sync.Mutex
	stateMu sync.RWMutex
	state   State

	listener  net.Listener
	server    *http.Server
	closeOnce sync.Once
	closeErr  error
}

var _ EngineDriver = (*MockDriver)(nil)

var mockStreamTokens = []string{"Hello", " from", " the", " mock", " server", "."}

// NewMockDriver starts a MockDriver and its in-process HTTP server on a random
// loopback port. The returned driver starts in StateUnloaded.
func NewMockDriver(id string, opts MockOptions) (*MockDriver, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New("mock driver: id is required")
	}
	if opts.WakeDelay < 0 {
		return nil, errors.New("mock driver: wake delay must be >= 0")
	}
	if opts.SleepDelay < 0 {
		return nil, errors.New("mock driver: sleep delay must be >= 0")
	}
	if opts.StreamTokenDelay < 0 {
		return nil, errors.New("mock driver: stream token delay must be >= 0")
	}
	if opts.VRAMRequiredMB < 0 {
		return nil, errors.New("mock driver: vram_mb must be >= 0")
	}
	if opts.HostRAMRequiredMB < 0 {
		return nil, errors.New("mock driver: host_ram_mb must be >= 0")
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("mock driver: listen: %w", err)
	}

	d := &MockDriver{
		id:       id,
		endpoint: "http://" + ln.Addr().String(),
		opts:     opts,
		state:    StateUnloaded,
		listener: ln,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", d.handleHealth)
	mux.HandleFunc("GET /healthz", d.handleHealth)
	mux.HandleFunc("GET /v1/models", d.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", d.handleChatCompletions)

	d.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = d.server.Serve(ln)
	}()

	return d, nil
}

// ID returns the configured model id.
func (d *MockDriver) ID() string { return d.id }

// Endpoint returns the mock server's base URL.
func (d *MockDriver) Endpoint() string { return d.endpoint }

// VRAMRequiredMB returns the configured simulated VRAM requirement.
func (d *MockDriver) VRAMRequiredMB() int64 { return d.opts.VRAMRequiredMB }

// HostRAMRequiredMB returns the configured simulated host RAM requirement.
func (d *MockDriver) HostRAMRequiredMB() int64 { return d.opts.HostRAMRequiredMB }

// IsPinned always returns false for the mock driver.
func (d *MockDriver) IsPinned() bool { return false }

// State returns the driver's current lifecycle state without waiting on any
// in-progress transition delay.
func (d *MockDriver) State(ctx context.Context) (State, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.state, nil
}

func (d *MockDriver) getState() State {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.state
}

func (d *MockDriver) setState(s State) {
	d.stateMu.Lock()
	d.state = s
	d.stateMu.Unlock()
}

// Acquire simulates waking the engine: Unloaded/SleepingL1/SleepingL2 ->
// Starting -> Active. The state reverts if ctx is cancelled during the delay.
func (d *MockDriver) Acquire(ctx context.Context) (string, error) {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	if err := ctx.Err(); err != nil {
		return "", err
	}

	from := d.getState()
	if from == StateActive {
		return d.endpoint, nil
	}
	switch from {
	case StateUnloaded, StateSleepingL1, StateSleepingL2:
	default:
		return "", invalidTransition("acquire", from, StateActive)
	}

	d.setState(StateStarting)
	if err := waitContext(ctx, d.opts.WakeDelay); err != nil {
		d.setState(from)
		return "", err
	}
	d.setState(StateActive)
	return d.endpoint, nil
}

// Release simulates putting the engine to sleep or unloading it. The engine
// remains in its previous state if ctx is cancelled during the delay.
func (d *MockDriver) Release(ctx context.Context, target State) error {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if !IsRestingState(target) {
		return fmt.Errorf("%w: %s", ErrUnsupportedTarget, target)
	}

	from := d.getState()
	if from == target {
		return nil
	}
	if !canRelease(from, target) {
		return invalidTransition("release", from, target)
	}

	if err := waitContext(ctx, d.opts.SleepDelay); err != nil {
		return err
	}
	d.setState(target)
	return nil
}

func canRelease(from, target State) bool {
	switch from {
	case StateActive:
		return target == StateSleepingL1 || target == StateSleepingL2 || target == StateUnloaded
	case StateSleepingL1:
		return target == StateSleepingL2 || target == StateUnloaded
	case StateSleepingL2:
		return target == StateUnloaded
	default:
		return false
	}
}

// Close gracefully shuts down the mock HTTP server. It is safe to call more
// than once.
func (d *MockDriver) Close(ctx context.Context) error {
	d.closeOnce.Do(func() {
		if d.server == nil {
			return
		}
		if err := d.server.Shutdown(ctx); err != nil {
			// Force-close if graceful shutdown timed out.
			_ = d.server.Close()
			d.closeErr = err
		}
	})
	return d.closeErr
}

func waitContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (d *MockDriver) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"model":  d.id,
		"state":  d.getState(),
	})
}

func (d *MockDriver) handleModels(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data": []map[string]any{{
			"id":       d.id,
			"object":   "model",
			"created":  0,
			"owned_by": "vramsched-mock",
		}},
	})
}

type mockChatRequest struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

func (d *MockDriver) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var req mockChatRequest
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": map[string]string{"message": "invalid JSON body: " + err.Error(), "type": "invalid_request_error"},
		})
		return
	}
	model := req.Model
	if model == "" {
		model = d.id
	}
	if !req.Stream {
		writeJSON(w, http.StatusOK, map[string]any{
			"id":     "chatcmpl-mock",
			"object": "chat.completion",
			"model":  model,
			"choices": []map[string]any{{
				"index": 0,
				"message": map[string]string{
					"role":    "assistant",
					"content": "Hello from the mock server.",
				},
				"finish_reason": "stop",
			}},
			"usage": map[string]int{
				"prompt_tokens":     1,
				"completion_tokens": len(mockStreamTokens),
				"total_tokens":      1 + len(mockStreamTokens),
			},
		})
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	for i, token := range mockStreamTokens {
		if err := waitContext(r.Context(), d.opts.StreamTokenDelay); err != nil {
			return
		}
		chunk := map[string]any{
			"id":     "chatcmpl-mock",
			"object": "chat.completion.chunk",
			"model":  model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{
					"role":    "assistant",
					"content": token,
				},
				"finish_reason": nil,
			}},
		}
		if i == len(mockStreamTokens)-1 {
			chunk["choices"].([]map[string]any)[0]["finish_reason"] = "stop"
		}
		payload, err := json.Marshal(chunk)
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return
		}
		flusher.Flush()
	}
	if _, err := io.WriteString(w, "data: [DONE]\n\n"); err != nil {
		return
	}
	flusher.Flush()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
