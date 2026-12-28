package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
)

type sseErrorPayload struct {
	Error struct {
		Message string         `json:"message"`
		Type    string         `json:"type"`
		Code    string         `json:"code"`
		Param   *any           `json:"param"`
		Details map[string]any `json:"details"`
	} `json:"error"`
}

func parseSSEErrorPayloads(t *testing.T, body string) []sseErrorPayload {
	t.Helper()
	var out []sseErrorPayload
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(payload), &obj); err != nil {
			continue
		}
		if _, ok := obj["error"]; !ok {
			continue
		}
		var ep sseErrorPayload
		if err := json.Unmarshal([]byte(payload), &ep); err != nil {
			t.Fatalf("decode error frame %q: %v", payload, err)
		}
		out = append(out, ep)
	}
	return out
}

func TestSSEKeepaliveCommitsAndStreams(t *testing.T) {
	mock := newMockDriver(t, "sse-mock", driver.MockOptions{
		WakeDelay:        300 * time.Millisecond,
		StreamTokenDelay: 5 * time.Millisecond,
	})
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 50 * time.Millisecond},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second})

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	body := string(bodyBytes)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("Cache-Control = %q", got)
	}
	if got := resp.Header.Get("X-Accel-Buffering"); got != "no" {
		t.Fatalf("X-Accel-Buffering = %q", got)
	}

	commentIdx := strings.Index(body, ": waking model...\n\n")
	if commentIdx < 0 {
		t.Fatalf("missing exact wake comment frame in body: %q", body)
	}
	dataIdx := strings.Index(body, "data: ")
	if dataIdx < 0 || commentIdx > dataIdx {
		t.Fatalf("wake comment not before first data byte: comment=%d data=%d body=%q", commentIdx, dataIdx, body)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("body does not end with exact [DONE] frame: %q", body)
	}
	if !strings.Contains(body, `"chat.completion.chunk"`) || !strings.Contains(body, "Hello") {
		t.Fatalf("streamed body missing real chunks: %q", body)
	}
}

func TestSSEAcquireFailureEmitsErrorFrameAndDone(t *testing.T) {
	mock := newMockDriver(t, "sse-timeout", driver.MockOptions{WakeDelay: 300 * time.Millisecond})
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 40 * time.Millisecond},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 50 * time.Millisecond})

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-timeout","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	bodyBytes, _ := io.ReadAll(resp.Body)
	body := string(bodyBytes)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s, want committed 200", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("missing exact trailing [DONE] frame: %q", body)
	}
	errs := parseSSEErrorPayloads(t, body)
	if len(errs) != 1 {
		t.Fatalf("error frames = %d, want 1; body=%q", len(errs), body)
	}
	e := errs[0].Error
	if !strings.Contains(e.Message, "model wake timed out") || e.Type != "timeout" || e.Code != "timeout" {
		t.Fatalf("error frame = %+v", e)
	}
	if e.Param != nil {
		t.Fatalf("param should be null, got %v", *e.Param)
	}
	if len(e.Details) != 0 {
		t.Fatalf("details should be omitted for nil, got %+v", e.Details)
	}
}

func TestSSEQueueFullFrameHasRetryAfterDetails(t *testing.T) {
	mock := newMockDriver(t, "sse-queue", driver.MockOptions{WakeDelay: 400 * time.Millisecond})
	mgr, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 40 * time.Millisecond},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second, MaxQueueDepth: 1})

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"sse-queue","messages":[]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	deadline := time.Now().Add(time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("sse-queue")
		if snap.State == driver.StateStarting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("model never reached Starting")
		}
		time.Sleep(5 * time.Millisecond)
	}

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-queue","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(bodyBytes)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		t.Fatalf("Retry-After header = %q, want empty after SSE commit", ra)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("missing exact trailing [DONE] frame: %q", body)
	}
	errs := parseSSEErrorPayloads(t, body)
	if len(errs) != 1 {
		t.Fatalf("error frames = %d, want 1; body=%q", len(errs), body)
	}
	e := errs[0].Error
	if !strings.Contains(e.Message, "model queue is full") || e.Type != "rate_limit_error" || e.Code != "rate_limit_exceeded" {
		t.Fatalf("error frame = %+v", e)
	}
	if e.Details == nil {
		t.Fatalf("queue-full frame missing details: %+v", e)
	}
	if got, ok := e.Details["retry_after_seconds"].(float64); !ok || got != 5 {
		t.Fatalf("details.retry_after_seconds = %#v, want 5", e.Details["retry_after_seconds"])
	}
	<-firstDone
}

func TestSSEUpstreamNon200EmitsErrorFrame(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"message":"boom","type":"server_error","code":"backend_broken"}}`))
	}))
	defer backend.Close()
	slow := &slowWakeDriver{id: "sse-upstream", endpoint: backend.URL, wakeDelay: 80 * time.Millisecond}
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 40 * time.Millisecond},
		manager.ModelOptions{Driver: slow, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-upstream","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(bodyBytes)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	if strings.Contains(body, "upstream_error") {
		t.Fatalf("expected reused upstream error fields, got %q", body)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("missing exact trailing [DONE] frame: %q", body)
	}
	errs := parseSSEErrorPayloads(t, body)
	if len(errs) != 1 {
		t.Fatalf("error frames = %d, want 1; body=%q", len(errs), body)
	}
	e := errs[0].Error
	if e.Message != "boom" || e.Type != "server_error" || e.Code != "backend_broken" {
		t.Fatalf("error frame = %+v", e)
	}
}

func TestSSEUpstreamNon200WithoutJSONUsesDefaultCode(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusBadGateway)
	}))
	defer backend.Close()
	slow := &slowWakeDriver{id: "sse-upstream-default", endpoint: backend.URL, wakeDelay: 50 * time.Millisecond}
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 40 * time.Millisecond},
		manager.ModelOptions{Driver: slow, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-upstream-default","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(bodyBytes)
	errs := parseSSEErrorPayloads(t, body)
	if len(errs) != 1 {
		t.Fatalf("error frames = %d, want 1; body=%q", len(errs), body)
	}
	e := errs[0].Error
	if e.Type != "upstream_error" || e.Code != "bad_gateway" {
		t.Fatalf("error frame = %+v", e)
	}
	if !strings.Contains(e.Message, "502") {
		t.Fatalf("default message = %q, want status mention", e.Message)
	}
}

func TestSSEPreCommitUnknownModelAndBodyLimitStayJSON(t *testing.T) {
	mock := newMockDriver(t, "sse-known", driver.MockOptions{WakeDelay: 100 * time.Millisecond})
	_, _, srv := newProxyHarness(t, Options{
		SSEKeepaliveInterval: 40 * time.Millisecond,
		MaxJSONBodyBytes:     128,
	}, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})

	// Unknown model with stream:true stays JSON 404.
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"unknown-model","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown model status = %d body=%s, want 404", resp.StatusCode, bodyBytes)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("unknown model Content-Type = %q, want JSON", got)
	}
	if strings.Contains(string(bodyBytes), ": waking model") {
		t.Fatalf("unknown model emitted SSE comment: %s", bodyBytes)
	}

	// Body limit with stream:true stays JSON 413.
	big := `{"model":"sse-known","stream":true,"messages":[],"pad":"` + strings.Repeat("x", 256) + `"}`
	resp, err = http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(big))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status = %d body=%s, want 413", resp.StatusCode, bodyBytes)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("oversized Content-Type = %q, want JSON", got)
	}
}

func TestSSEAudioRouteNeverCommitsSSE(t *testing.T) {
	mock := newMockDriver(t, "sse-audio", driver.MockOptions{WakeDelay: 100 * time.Millisecond})
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 30 * time.Millisecond},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})

	resp, err := http.Post(srv.URL+"/v1/audio/speech", "application/json",
		strings.NewReader(`{"model":"sse-audio","stream":true,"input":"hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if got := resp.Header.Get("Content-Type"); strings.HasPrefix(got, "text/event-stream") {
		t.Fatalf("audio route committed SSE: Content-Type=%q body=%s", got, bodyBytes)
	}
	if strings.Contains(string(bodyBytes), ": waking model") {
		t.Fatalf("audio route emitted wake comment: %s", bodyBytes)
	}
}

func TestSSEIntervalZeroUsesLegacyBlockingPath(t *testing.T) {
	mock := newMockDriver(t, "sse-legacy", driver.MockOptions{
		WakeDelay:        100 * time.Millisecond,
		StreamTokenDelay: 5 * time.Millisecond,
	})
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 0},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-legacy","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(bodyBytes)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	if strings.Contains(body, ": waking model") {
		t.Fatalf("interval 0 emitted keepalive comment: %q", body)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("legacy stream missing [DONE]: %q", body)
	}
}

func TestSSEDisconnectMidWakeCancelsAndReleases(t *testing.T) {
	mock := newMockDriver(t, "sse-disconnect", driver.MockOptions{WakeDelay: 200 * time.Millisecond})
	mgr, px, _ := newProxyHarness(t, Options{SSEKeepaliveInterval: 25 * time.Millisecond},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})
	var activeHandlers atomic.Int32
	inner := px.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		activeHandlers.Add(1)
		defer activeHandlers.Add(-1)
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"sse-disconnect","stream":true,"messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	buf := make([]byte, 64)
	if _, err := resp.Body.Read(buf); err != nil {
		t.Fatalf("read first SSE bytes: %v", err)
	}
	cancel()
	resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("sse-disconnect")
		if snap.InFlight == 0 && snap.State != driver.StateStarting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after disconnect: state=%s inFlight=%d", snap.State, snap.InFlight)
		}
		time.Sleep(5 * time.Millisecond)
	}
	handlerDeadline := time.Now().Add(time.Second)
	for activeHandlers.Load() != 0 {
		if time.Now().After(handlerDeadline) {
			t.Fatal("request handler goroutine did not exit after client disconnect")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Give the aborted wake goroutine time to finish and assert no waiter leaked.
	time.Sleep(250 * time.Millisecond)
	snap, _ := mgr.ModelSnapshot("sse-disconnect")
	if snap.InFlight != 0 || snap.Queued != 0 {
		t.Fatalf("leaked counters after disconnect: inFlight=%d queued=%d", snap.InFlight, snap.Queued)
	}
	// A fresh request must still succeed and stream.
	resp2, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-disconnect","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), "data: [DONE]") {
		t.Fatalf("follow-up stream failed: status=%d body=%s", resp2.StatusCode, bodyBytes)
	}
}

func TestSSEKeepaliveDuringActiveSleepTransition(t *testing.T) {
	// Model is Active but a sleep transition (evict to L1) is in progress.
	// Acquire queues behind the transition, so SSE keepalives must flow.
	// Before the shouldCommitSSE fix, State==Active short-circuited to the
	// legacy blocking path and no keepalives were sent.
	mock := newMockDriver(t, "sse-active-sleep", driver.MockOptions{
		WakeDelay:        10 * time.Millisecond,
		SleepDelay:       300 * time.Millisecond,
		StreamTokenDelay: 5 * time.Millisecond,
	})
	mgr, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 40 * time.Millisecond},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second})

	// Wake the model to Active first.
	if err := mgr.Wake(context.Background(), "sse-active-sleep", manager.PriorityInteractive); err != nil {
		t.Fatalf("wake: %v", err)
	}
	snap, _ := mgr.ModelSnapshot("sse-active-sleep")
	if snap.State != driver.StateActive {
		t.Fatalf("state after wake = %s, want Active", snap.State)
	}

	// Start a slow evict to SleepingL1. State stays Active during the
	// transition; only the transition flag marks it as busy.
	evictDone := make(chan error, 1)
	go func() {
		evictDone <- mgr.Evict(context.Background(), "sse-active-sleep", driver.StateSleepingL1)
	}()

	// Wait until the snapshot shows Active + transition in progress.
	deadline := time.Now().Add(2 * time.Second)
	for {
		snap, _ = mgr.ModelSnapshot("sse-active-sleep")
		if snap.State == driver.StateActive && snap.Transition != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never saw Active+transition: state=%s transition=%q", snap.State, snap.Transition)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Send a streaming request while the sleep transition is running.
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-active-sleep","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	body := string(bodyBytes)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream; charset=utf-8" {
		t.Fatalf("Content-Type = %q, want text/event-stream (SSE should be committed during Active+transition)", got)
	}
	if !strings.Contains(body, ": waking model...\n\n") {
		t.Fatalf("missing keepalive comment during Active+transition: %q", body)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("missing trailing [DONE]: %q", body)
	}
	if err := <-evictDone; err != nil {
		t.Fatalf("evict: %v", err)
	}
}

func TestSSELenientStreamParse(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":"true"}`))
	model, stream, err := PeekJSONModel(req)
	if err != nil || model != "m" || stream {
		t.Fatalf("string stream: model=%q stream=%v err=%v, want m/false/nil", model, stream, err)
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true}`))
	model, stream, err = PeekJSONModel(req)
	if err != nil || model != "m" || !stream {
		t.Fatalf("bool stream: model=%q stream=%v err=%v, want m/true/nil", model, stream, err)
	}

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer backend.Close()
	slow := &slowWakeDriver{id: "sse-lenient", endpoint: backend.URL, wakeDelay: 80 * time.Millisecond}
	_, _, srv := newProxyHarness(t, Options{SSEKeepaliveInterval: 20 * time.Millisecond},
		manager.ModelOptions{Driver: slow, IdleTTL: time.Minute, StartupTimeout: time.Second})
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"sse-lenient","stream":"true","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, bodyBytes)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("lenient string stream treated as SSE: Content-Type=%q body=%s", got, bodyBytes)
	}
}

// slowWakeDriver is a minimal non-blocking-lifecycle driver used to point an
// unloaded/Sleeping model at a test-controlled backend endpoint.
type slowWakeDriver struct {
	id        string
	endpoint  string
	wakeDelay time.Duration

	mu    sync.Mutex
	state driver.State
}

func (d *slowWakeDriver) ID() string { return d.id }

func (d *slowWakeDriver) State(ctx context.Context) (driver.State, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == "" {
		return driver.StateUnloaded, nil
	}
	return d.state, nil
}

func (d *slowWakeDriver) Acquire(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d.mu.Lock()
	d.state = driver.StateStarting
	d.mu.Unlock()
	if d.wakeDelay > 0 {
		timer := time.NewTimer(d.wakeDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			d.mu.Lock()
			d.state = driver.StateUnloaded
			d.mu.Unlock()
			return "", ctx.Err()
		case <-timer.C:
		}
	}
	d.mu.Lock()
	d.state = driver.StateActive
	d.mu.Unlock()
	return d.endpoint, nil
}

func (d *slowWakeDriver) Release(ctx context.Context, target driver.State) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !driver.IsRestingState(target) {
		return errors.Join(driver.ErrUnsupportedTarget, targetErr(target))
	}
	d.mu.Lock()
	d.state = target
	d.mu.Unlock()
	return nil
}

func targetErr(target driver.State) error {
	return errors.New("unsupported target " + string(target))
}

func (d *slowWakeDriver) VRAMRequiredMB() int64    { return 0 }
func (d *slowWakeDriver) HostRAMRequiredMB() int64 { return 0 }
func (d *slowWakeDriver) IsPinned() bool           { return false }
