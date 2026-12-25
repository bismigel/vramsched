package driver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func newTestMock(t *testing.T, opts MockOptions) *MockDriver {
	t.Helper()
	d, err := NewMockDriver("mock-model", opts)
	if err != nil {
		t.Fatalf("NewMockDriver: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := d.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return d
}

func TestMockDriverLifecycle(t *testing.T) {
	d := newTestMock(t, MockOptions{
		WakeDelay:         80 * time.Millisecond,
		SleepDelay:        40 * time.Millisecond,
		VRAMRequiredMB:    16384,
		HostRAMRequiredMB: 8192,
	})
	ctx := context.Background()

	if d.ID() != "mock-model" {
		t.Errorf("ID = %q", d.ID())
	}
	if d.IsPinned() {
		t.Error("mock driver must not be pinned")
	}
	if d.VRAMRequiredMB() != 16384 || d.HostRAMRequiredMB() != 8192 {
		t.Errorf("memory requirements = %d/%d", d.VRAMRequiredMB(), d.HostRAMRequiredMB())
	}

	assertState(t, d, StateUnloaded)

	type acquireResult struct {
		endpoint string
		err      error
	}
	acquired := make(chan acquireResult, 1)
	go func() {
		endpoint, err := d.Acquire(ctx)
		acquired <- acquireResult{endpoint, err}
	}()

	waitForState(t, d, StateStarting, time.Second)
	if got := d.getState(); got != StateStarting {
		t.Fatalf("state during wake = %s, want Starting", got)
	}

	res := <-acquired
	if res.err != nil {
		t.Fatalf("Acquire: %v", res.err)
	}
	if res.endpoint != d.Endpoint() {
		t.Errorf("endpoint = %q, want %q", res.endpoint, d.Endpoint())
	}
	assertState(t, d, StateActive)

	// Acquire while Active is an idempotent no-op returning the same endpoint.
	endpoint, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire while active: %v", err)
	}
	if endpoint != res.endpoint {
		t.Errorf("endpoint changed: %q != %q", endpoint, res.endpoint)
	}

	if err := d.Release(ctx, StateSleepingL1); err != nil {
		t.Fatalf("Release(SleepingL1): %v", err)
	}
	assertState(t, d, StateSleepingL1)

	// Re-acquire from sleep must pass through Starting and return to Active.
	reacquired := make(chan acquireResult, 1)
	go func() {
		endpoint, err := d.Acquire(ctx)
		reacquired <- acquireResult{endpoint, err}
	}()
	waitForState(t, d, StateStarting, time.Second)
	res = <-reacquired
	if res.err != nil {
		t.Fatalf("Acquire from sleep: %v", res.err)
	}
	assertState(t, d, StateActive)

	// Deeper sleep levels and unload are valid resting transitions.
	if err := d.Release(ctx, StateSleepingL2); err != nil {
		t.Fatalf("Release(SleepingL2): %v", err)
	}
	assertState(t, d, StateSleepingL2)
	if err := d.Release(ctx, StateSleepingL2); err != nil {
		t.Fatalf("Release(SleepingL2) idempotent: %v", err)
	}
	if err := d.Release(ctx, StateUnloaded); err != nil {
		t.Fatalf("Release(Unloaded): %v", err)
	}
	assertState(t, d, StateUnloaded)
}

func TestMockDriverSleepLevelTransitions(t *testing.T) {
	d := newTestMock(t, MockOptions{})
	ctx := context.Background()

	if _, err := d.Acquire(ctx); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := d.Release(ctx, StateSleepingL1); err != nil {
		t.Fatalf("Release(SleepingL1): %v", err)
	}
	if err := d.Release(ctx, StateSleepingL2); err != nil {
		t.Fatalf("Release(SleepingL1 -> SleepingL2): %v", err)
	}
	assertState(t, d, StateSleepingL2)
	if err := d.Release(ctx, StateUnloaded); err != nil {
		t.Fatalf("Release(SleepingL2 -> Unloaded): %v", err)
	}
	assertState(t, d, StateUnloaded)

	// SleepingL2 cannot move back to a shallower sleep without waking.
	if err := d.Release(ctx, StateSleepingL1); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("Release(Unloaded -> SleepingL1) error = %v, want ErrInvalidTransition", err)
	}
}

func TestMockDriverInvalidTransitions(t *testing.T) {
	d := newTestMock(t, MockOptions{})
	ctx := context.Background()

	if err := d.Release(ctx, StateActive); !errors.Is(err, ErrUnsupportedTarget) {
		t.Fatalf("Release(Active) error = %v, want ErrUnsupportedTarget", err)
	}
	if err := d.Release(ctx, StateStarting); !errors.Is(err, ErrUnsupportedTarget) {
		t.Fatalf("Release(Starting) error = %v, want ErrUnsupportedTarget", err)
	}
	if err := d.Release(ctx, StateSleepingL1); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("Release from Unloaded error = %v, want ErrInvalidTransition", err)
	}

	if _, err := d.Acquire(ctx); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := d.Release(ctx, StateSleepingL1); err != nil {
		t.Fatalf("Release(SleepingL1): %v", err)
	}
	if err := d.Release(ctx, StateSleepingL1); err != nil {
		t.Fatalf("Release(SleepingL1) idempotent: %v", err)
	}
}

func TestMockDriverAcquireRespectsContext(t *testing.T) {
	d := newTestMock(t, MockOptions{WakeDelay: 5 * time.Second})
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		_, err := d.Acquire(ctx)
		done <- err
	}()
	waitForState(t, d, StateStarting, time.Second)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Acquire did not return after context cancellation")
	}
	assertState(t, d, StateUnloaded)
}

func TestMockDriverReleaseRespectsContext(t *testing.T) {
	d := newTestMock(t, MockOptions{SleepDelay: 5 * time.Second})
	ctx := context.Background()
	if _, err := d.Acquire(ctx); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	releaseCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := d.Release(releaseCtx, StateSleepingL1)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Release error = %v, want context.DeadlineExceeded", err)
	}
	assertState(t, d, StateActive)
}

func TestNewMockDriverValidation(t *testing.T) {
	if _, err := NewMockDriver("", MockOptions{}); err == nil {
		t.Error("expected error for empty id")
	}
	if _, err := NewMockDriver("m", MockOptions{WakeDelay: -time.Second}); err == nil {
		t.Error("expected error for negative wake delay")
	}
	if _, err := NewMockDriver("m", MockOptions{SleepDelay: -time.Second}); err == nil {
		t.Error("expected error for negative sleep delay")
	}
	if _, err := NewMockDriver("m", MockOptions{StreamTokenDelay: -time.Second}); err == nil {
		t.Error("expected error for negative stream token delay")
	}
	if _, err := NewMockDriver("m", MockOptions{VRAMRequiredMB: -1}); err == nil {
		t.Error("expected error for negative VRAM")
	}
	if _, err := NewMockDriver("m", MockOptions{HostRAMRequiredMB: -1}); err == nil {
		t.Error("expected error for negative host RAM")
	}
}

func TestMockServerHealthAndModels(t *testing.T) {
	d := newTestMock(t, MockOptions{})
	endpoint, err := d.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	resp, err := http.Get(endpoint + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d", resp.StatusCode)
	}

	resp2, err := http.Get(endpoint + "/v1/models")
	if err != nil {
		t.Fatalf("GET /v1/models: %v", err)
	}
	defer resp2.Body.Close()
	var models struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&models); err != nil {
		t.Fatalf("decode models: %v", err)
	}
	if len(models.Data) != 1 || models.Data[0].ID != "mock-model" {
		t.Fatalf("models = %+v", models)
	}
}

func TestMockServerChatCompletionsStreamsSSE(t *testing.T) {
	d := newTestMock(t, MockOptions{StreamTokenDelay: 5 * time.Millisecond})
	endpoint, err := d.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, endpoint+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST chat completions: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	var dataLines []string
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			dataLines = append(dataLines, strings.TrimPrefix(line, "data: "))
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan SSE: %v", err)
	}
	if len(dataLines) != len(mockStreamTokens)+1 {
		t.Fatalf("got %d data lines (%v), want %d", len(dataLines), dataLines, len(mockStreamTokens)+1)
	}
	if dataLines[len(dataLines)-1] != "[DONE]" {
		t.Fatalf("last SSE line = %q, want [DONE]", dataLines[len(dataLines)-1])
	}
	var chunk map[string]any
	if err := json.Unmarshal([]byte(dataLines[0]), &chunk); err != nil {
		t.Fatalf("first chunk invalid JSON: %v", err)
	}
	if chunk["object"] != "chat.completion.chunk" {
		t.Errorf("chunk object = %v", chunk["object"])
	}
}

func TestMockServerChatCompletionsNonStream(t *testing.T) {
	d := newTestMock(t, MockOptions{})
	endpoint, err := d.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	resp, err := http.Post(endpoint+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock-model","stream":false}`))
	if err != nil {
		t.Fatalf("POST chat completions: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if result["object"] != "chat.completion" {
		t.Errorf("object = %v", result["object"])
	}
}

func TestMockServerRejectsInvalidJSON(t *testing.T) {
	d := newTestMock(t, MockOptions{})
	endpoint, err := d.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	resp, err := http.Post(endpoint+"/v1/chat/completions", "application/json", strings.NewReader(`{not-json`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

func assertState(t *testing.T, d *MockDriver, want State) {
	t.Helper()
	got, err := d.State(context.Background())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if got != want {
		t.Fatalf("state = %s, want %s", got, want)
	}
}

func waitForState(t *testing.T, d *MockDriver, want State, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got, err := d.State(context.Background())
		if err != nil {
			t.Fatalf("State: %v", err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for state %s (last %s)", want, got)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
