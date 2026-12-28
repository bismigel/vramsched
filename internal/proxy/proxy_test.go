package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/telemetry"
)

func newMockDriver(t *testing.T, id string, opts driver.MockOptions) *driver.MockDriver {
	t.Helper()
	d, err := driver.NewMockDriver(id, opts)
	if err != nil {
		t.Fatalf("NewMockDriver: %v", err)
	}
	return d
}

func setupProxy(t *testing.T, models ...manager.ModelOptions) (*manager.Manager, *Proxy, *httptest.Server) {
	t.Helper()
	metrics := obs.NewMetrics()
	mgr, err := manager.NewManager(manager.ManagerOptions{
		Models:  models,
		Metrics: metrics,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mgr.Close(ctx)
	})
	registry := cluster.NewRegistry(30 * time.Second)
	leases := lease.NewManager(nil, 5*time.Minute, time.Hour)
	p := New(Options{
		Manager:     mgr,
		Leases:      leases,
		Registry:    registry,
		Metrics:     metrics,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		MetricsPath: "/metrics",
	})
	srv := httptest.NewServer(p.Handler())
	t.Cleanup(srv.Close)
	return mgr, p, srv
}

func TestProxyStreamsSSEUnbuffered(t *testing.T) {
	mock := newMockDriver(t, "mock-stream", driver.MockOptions{StreamTokenDelay: 60 * time.Millisecond})
	_, _, srv := setupProxy(t, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second})

	body := `{"model":"mock-stream","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d body=%s", resp.StatusCode, b)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content-type = %q", ct)
	}
	start := time.Now()
	var firstAt, lastAt time.Time
	var dataLines []string
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			if firstAt.IsZero() {
				firstAt = time.Now()
			}
			lastAt = time.Now()
			dataLines = append(dataLines, strings.TrimPrefix(line, "data: "))
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(dataLines) < 2 || dataLines[len(dataLines)-1] != "[DONE]" {
		t.Fatalf("unexpected SSE lines: %v", dataLines)
	}
	if firstAt.IsZero() {
		t.Fatal("no SSE data")
	}
	if firstAt.Sub(start) > 250*time.Millisecond {
		t.Fatalf("first chunk delayed too long: %v", firstAt.Sub(start))
	}
	// Six tokens at ~60ms each: if the proxy buffered the response, the first
	// and last chunks would arrive together. They must be spread out.
	if lastAt.Sub(firstAt) < 150*time.Millisecond {
		t.Fatalf("SSE chunks arrived together (first-last=%v); proxy buffered stream", lastAt.Sub(firstAt))
	}
}

func TestProxyModelsListsAllStates(t *testing.T) {
	m1 := newMockDriver(t, "model-one", driver.MockOptions{})
	m2 := newMockDriver(t, "model-two", driver.MockOptions{})
	mgr, _, srv := setupProxy(t,
		manager.ModelOptions{Driver: m1, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: m2, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "model-one", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("model-one")
	if err := mgr.Evict(ctx, "model-one", driver.StateSleepingL1); err != nil {
		t.Fatal(err)
	}

	resp, err := http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out struct {
		Data []struct {
			ID    string `json:"id"`
			State string `json:"state"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	states := map[string]string{}
	for _, d := range out.Data {
		states[d.ID] = d.State
	}
	if len(states) != 2 {
		t.Fatalf("models = %+v", out.Data)
	}
	if states["model-one"] != "SleepingL1" {
		t.Errorf("model-one state = %q, want SleepingL1", states["model-one"])
	}
	if states["model-two"] != "Unloaded" {
		t.Errorf("model-two state = %q, want Unloaded", states["model-two"])
	}
}

func TestProxyMultipartAudioAndPriorityHeaders(t *testing.T) {
	var gotModel, gotFile, gotPriority, gotHolder, gotCT string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/audio/transcriptions" {
			http.NotFound(w, r)
			return
		}
		gotPriority = r.Header.Get("X-GPU-Priority")
		gotHolder = r.Header.Get("X-GPU-Holder")
		gotCT = r.Header.Get("Content-Type")
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotModel = r.FormValue("model")
		f, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer f.Close()
		b, _ := io.ReadAll(f)
		gotFile = string(b)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"text": "hello"})
	}))
	defer backend.Close()

	pinned, err := driver.NewPinnedDriver(driver.PinnedOptions{ID: "whisper", Endpoint: backend.URL, VRAMRequiredMB: 1024})
	if err != nil {
		t.Fatal(err)
	}
	mgr, _, srv := setupProxy(t, manager.ModelOptions{Driver: pinned, IdleTTL: time.Minute, StartupTimeout: time.Second})

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	if err := writer.WriteField("model", "whisper"); err != nil {
		t.Fatal(err)
	}
	part, err := writer.CreateFormFile("file", "audio.wav")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write([]byte("RIFF-fake-audio")); err != nil {
		t.Fatal(err)
	}
	_ = writer.Close()

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/audio/transcriptions", &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("X-GPU-Priority", "batch")
	req.Header.Set("X-GPU-Holder", "voice-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST audio: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status=%d body=%s", resp.StatusCode, b)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if gotModel != "whisper" || gotFile != "RIFF-fake-audio" {
		t.Fatalf("backend got model=%q file=%q", gotModel, gotFile)
	}
	if gotPriority != "batch" || gotHolder != "voice-test" {
		t.Fatalf("priority=%q holder=%q", gotPriority, gotHolder)
	}
	if !strings.HasPrefix(gotCT, "multipart/form-data") {
		t.Fatalf("content-type = %q", gotCT)
	}
	deadline := time.Now().Add(time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("whisper")
		if snap.InFlight == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("inFlight leaked = %d", snap.InFlight)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestProxyJSONBodyRewind(t *testing.T) {
	mock := newMockDriver(t, "mock-json", driver.MockOptions{})
	_, _, srv := setupProxy(t, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock-json","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status=%d body=%s", resp.StatusCode, b)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["object"] != "chat.completion" {
		t.Fatalf("object = %v", out["object"])
	}
}

func TestProxyStatusResponsiveDuringWake(t *testing.T) {
	mock := newMockDriver(t, "slow-wake", driver.MockOptions{WakeDelay: 250 * time.Millisecond})
	mgr, _, srv := setupProxy(t, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second})
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		req, _ := http.NewRequestWithContext(reqCtx, http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"slow-wake","stream":false}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()

	deadline := time.Now().Add(time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("slow-wake")
		if snap.State == driver.StateStarting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("model never reached Starting (state=%s)", snap.State)
		}
		time.Sleep(5 * time.Millisecond)
	}

	client := &http.Client{Timeout: 200 * time.Millisecond}
	start := time.Now()
	resp, err := client.Get(srv.URL + "/status")
	if err != nil {
		t.Fatalf("/status blocked during wake: %v", err)
	}
	elapsed := time.Since(start)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if elapsed > 150*time.Millisecond {
		t.Fatalf("/status took %v during wake; should be immediate", elapsed)
	}
	// Wait for the wake to settle before cleanup.
	deadline = time.Now().Add(2 * time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("slow-wake")
		if snap.State == driver.StateActive {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wake did not complete")
		}
		time.Sleep(5 * time.Millisecond)
	}
	<-done
}

func TestProxyLeaseAPIAndMetrics(t *testing.T) {
	mock := newMockDriver(t, "lease-model", driver.MockOptions{})
	_, px, srv := setupProxy(t, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})
	px.metrics.IncEviction("lease-model", "SleepingL2")
	px.metrics.ObserveSwap("lease-model", "wake", 0.1)
	px.metrics.ObserveQueueWait("lease-model", "api", 0.05)

	body := `{"vram_mb":2048,"ttl":"2m","holder":"trainer","priority":"batch","node_selector":{"gpu.vendor":"nvidia"}}`
	resp, err := http.Post(srv.URL+"/v1/leases", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var created lease.Lease
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || created.ID == "" || created.VRAMMB != 2048 {
		t.Fatalf("create lease: status=%d lease=%+v", resp.StatusCode, created)
	}

	resp, err = http.Post(srv.URL+"/v1/leases/"+created.ID+"/renew", "application/json", strings.NewReader(`{"ttl":"3m"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("renew status = %d", resp.StatusCode)
	}

	resp, err = http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metricsBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d", resp.StatusCode)
	}
	for _, name := range []string{
		"scheduler_model_state",
		"scheduler_active_leases",
		"scheduler_evictions_total",
		"scheduler_swap_duration_seconds",
		"scheduler_queue_wait_seconds",
	} {
		if !bytes.Contains(metricsBody, []byte(name)) {
			t.Errorf("metrics missing %s", name)
		}
	}

	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/v1/leases/"+created.ID, nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete status = %d", resp.StatusCode)
	}
}

func TestPeekJSONModelRewindsBody(t *testing.T) {
	original := `{"model":"m1","input":"hello"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(original))
	model, stream, err := PeekJSONModel(req)
	if err != nil || model != "m1" || stream {
		t.Fatalf("model=%q stream=%v err=%v", model, stream, err)
	}
	rewound, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(rewound) != original {
		t.Fatalf("body not rewound: %q", rewound)
	}
	if _, err := ParseJSONModel([]byte(`{bad`)); err == nil {
		t.Fatal("expected invalid JSON error")
	}
}

func TestPeekMultipartModelRequiresModelField(t *testing.T) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, _ := w.CreateFormFile("file", "a.wav")
	_, _ = part.Write([]byte("abc"))
	_ = w.Close()
	req := httptest.NewRequest(http.MethodPost, "/v1/audio/transcriptions", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	if _, cleanup, err := PeekMultipartModel(req); err == nil {
		cleanup()
		t.Fatal("expected missing model error")
	}
}

func newProxyHarness(t *testing.T, opts Options, models ...manager.ModelOptions) (*manager.Manager, *Proxy, *httptest.Server) {
	t.Helper()
	metrics := opts.Metrics
	if metrics == nil {
		metrics = obs.NewMetrics()
	}
	mgr, err := manager.NewManager(manager.ManagerOptions{
		Models:  models,
		Metrics: metrics,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mgr.Close(ctx)
	})
	registry := opts.Registry
	if registry == nil {
		registry = cluster.NewRegistry(30 * time.Second)
	}
	leases := opts.Leases
	if leases == nil {
		leases = lease.NewManager(nil, 5*time.Minute, time.Hour)
	}
	opts.Manager = mgr
	opts.Registry = registry
	opts.Leases = leases
	opts.Metrics = metrics
	opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if opts.MetricsPath == "" {
		opts.MetricsPath = "/metrics"
	}
	p := New(opts)
	srv := httptest.NewServer(p.Handler())
	t.Cleanup(srv.Close)
	return mgr, p, srv
}

func TestProxyNewRoutes(t *testing.T) {
	var mu sync.Mutex
	var gotPaths []string
	var gotModel string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPaths = append(gotPaths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/v1/audio/translations" {
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			gotModel = r.FormValue("model")
			mu.Unlock()
		} else {
			var payload struct {
				Model string `json:"model"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			gotModel = payload.Model
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer backend.Close()
	pinned, err := driver.NewPinnedDriver(driver.PinnedOptions{ID: "pinned-m", Endpoint: backend.URL, VRAMRequiredMB: 1024})
	if err != nil {
		t.Fatal(err)
	}
	_, _, srv := newProxyHarness(t, Options{}, manager.ModelOptions{Driver: pinned, IdleTTL: time.Minute, StartupTimeout: time.Second})

	for _, path := range []string{"/v1/completions", "/v1/responses", "/v1/rerank", "/v1/chat/completions", "/v1/embeddings"} {
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(`{"model":"pinned-m","input":"x"}`))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || out["ok"] != true {
			t.Fatalf("POST %s status=%d body=%v", path, resp.StatusCode, out)
		}
	}

	// /v1/audio/translations multipart route.
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("model", "pinned-m")
	part, _ := mw.CreateFormFile("file", "a.wav")
	_, _ = part.Write([]byte("audio-bytes"))
	_ = mw.Close()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/audio/translations", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("translations status = %d", resp.StatusCode)
	}
	mu.Lock()
	if gotModel != "pinned-m" {
		t.Errorf("translations model = %q", gotModel)
	}
	mu.Unlock()

	// GET /v1/models/{id}
	resp, err = http.Get(srv.URL + "/v1/models/pinned-m")
	if err != nil {
		t.Fatal(err)
	}
	var modelObj map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&modelObj)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || modelObj["id"] != "pinned-m" {
		t.Fatalf("GET model status=%d obj=%v", resp.StatusCode, modelObj)
	}
	resp, err = http.Get(srv.URL + "/v1/models/nope")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing model status = %d", resp.StatusCode)
	}
}

func TestProxyAliasAndUpstreamRewrite(t *testing.T) {
	var mu sync.Mutex
	var gotModel string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
		mu.Lock()
		gotModel = payload.Model
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer backend.Close()
	pinned, _ := driver.NewPinnedDriver(driver.PinnedOptions{ID: "canonical-model", Endpoint: backend.URL, VRAMRequiredMB: 1024})
	_, _, srv := newProxyHarness(t, Options{
		ModelAliases:  map[string]string{"fast-coder": "canonical-model"},
		ModelUpstream: map[string]string{"canonical-model": "qwen35-4b-upstream"},
	}, manager.ModelOptions{Driver: pinned, IdleTTL: time.Minute, StartupTimeout: time.Second})

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"fast-coder","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	mu.Lock()
	if gotModel != "qwen35-4b-upstream" {
		t.Fatalf("upstream received model = %q, want qwen35-4b-upstream", gotModel)
	}
	mu.Unlock()

	// GET /v1/models includes alias and canonical.
	resp, err = http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Data []struct {
			ID      string   `json:"id"`
			Aliases []string `json:"aliases"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	ids := map[string]bool{}
	for _, d := range list.Data {
		ids[d.ID] = true
	}
	if !ids["canonical-model"] || !ids["fast-coder"] {
		t.Fatalf("models list = %+v", list.Data)
	}
	resp, err = http.Get(srv.URL + "/v1/models/fast-coder")
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&obj)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || obj["id"] != "fast-coder" || obj["alias_of"] != "canonical-model" {
		t.Fatalf("alias model get = %d %v", resp.StatusCode, obj)
	}
}

func TestProxyMultipartBodyLimitReturns413(t *testing.T) {
	pinned, _ := driver.NewPinnedDriver(driver.PinnedOptions{ID: "whisper", Endpoint: "http://127.0.0.1:1", VRAMRequiredMB: 1024})
	_, _, srv := newProxyHarness(t, Options{MaxMultipartBodyBytes: 1024},
		manager.ModelOptions{Driver: pinned, IdleTTL: time.Minute, StartupTimeout: time.Second})
	before, _ := filepath.Glob(filepath.Join(os.TempDir(), "vramsched-multipart-*"))

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("model", "whisper")
	part, _ := mw.CreateFormFile("file", "big.wav")
	_, _ = part.Write(bytes.Repeat([]byte("x"), 4096))
	_ = mw.Close()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/audio/transcriptions", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d body=%s, want 413", resp.StatusCode, b)
	}
	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&errResp)
	if errResp.Error.Code != "request_too_large" {
		t.Fatalf("error.code = %q", errResp.Error.Code)
	}
	after, _ := filepath.Glob(filepath.Join(os.TempDir(), "vramsched-multipart-*"))
	beforeSet := map[string]bool{}
	for _, f := range before {
		beforeSet[f] = true
	}
	for _, f := range after {
		if !beforeSet[f] {
			t.Errorf("temp spool file leaked: %s", f)
		}
	}
}

func TestProxyQueueFullReturns429WithRetryAfter(t *testing.T) {
	mock := newMockDriver(t, "capped", driver.MockOptions{WakeDelay: 250 * time.Millisecond})
	_, _, srv := newProxyHarness(t, Options{}, manager.ModelOptions{
		Driver: mock, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second, MaxQueueDepth: 1,
	})
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"capped","messages":[]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	// Wait until model enters Starting.
	deadline := time.Now().Add(time.Second)
	for {
		resp, err := http.Get(srv.URL + "/status")
		if err == nil {
			var st statusResponse
			_ = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			if len(st.Models) == 1 && st.Models[0].State == driver.StateStarting {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("model never reached Starting")
		}
		time.Sleep(5 * time.Millisecond)
	}
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"capped","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d body=%s, want 429", resp.StatusCode, body)
	}
	if ra := resp.Header.Get("Retry-After"); ra != "5" {
		t.Fatalf("Retry-After = %q, want 5", ra)
	}
	var errResp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &errResp)
	if errResp.Error.Code != "rate_limit_exceeded" {
		t.Fatalf("error.code = %q", errResp.Error.Code)
	}
	<-firstDone
}

func TestProxyAuthMiddleware(t *testing.T) {
	mock := newMockDriver(t, "m1", driver.MockOptions{})
	_, _, srv := newProxyHarness(t, Options{
		Auth: AuthOptions{APIKeys: []string{"sk-infer"}, AdminToken: "admin-tok", ClusterToken: "cluster-tok"},
	}, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})

	// Public endpoints stay open.
	for _, path := range []string{"/healthz", "/metrics"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d, want 200 without auth", path, resp.StatusCode)
		}
	}
	do := func(method, path, token, body string) *http.Response {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}
	// Inference route rejects missing/wrong and accepts API key or admin token.
	r := do(http.MethodPost, "/v1/chat/completions", "", `{"model":"m1"}`)
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing key status = %d", r.StatusCode)
	}
	r = do(http.MethodPost, "/v1/chat/completions", "wrong", `{"model":"m1"}`)
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong key status = %d", r.StatusCode)
	}
	r = do(http.MethodPost, "/v1/chat/completions", "sk-infer", `{"model":"m1"}`)
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("api key status = %d", r.StatusCode)
	}
	// Admin routes require admin token only.
	r = do(http.MethodGet, "/status", "sk-infer", "")
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status with api key = %d, want 401", r.StatusCode)
	}
	r = do(http.MethodGet, "/status", "admin-tok", "")
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("status with admin token = %d", r.StatusCode)
	}
	r = do(http.MethodGet, "/v1/leases", "admin-tok", "")
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("leases with admin token = %d", r.StatusCode)
	}
	r = do(http.MethodGet, "/v1/leases", "", "")
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("leases without auth = %d", r.StatusCode)
	}
	// Cluster routes require cluster token only.
	r = do(http.MethodPost, "/api/v1/nodes/heartbeat", "admin-tok", `{"node_id":"n1"}`)
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("heartbeat with admin token = %d, want 401", r.StatusCode)
	}
	r = do(http.MethodPost, "/api/v1/nodes/heartbeat", "cluster-tok", `{"node_id":"n1"}`)
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat with cluster token = %d", r.StatusCode)
	}
	// Admin model control endpoint.
	r = do(http.MethodPost, "/api/v1/models/m1/wake", "", "")
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wake without auth = %d", r.StatusCode)
	}
	r = do(http.MethodPost, "/api/v1/models/m1/wake", "admin-tok", "")
	r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("wake with admin token = %d", r.StatusCode)
	}
}

func TestProxyCentralOnlyLeaseForwarding(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	var renewedID, deletedID string
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/leases":
			var req lease.Request
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(lease.Lease{
				ID: "lse_remote", Holder: req.Holder, VRAMMB: req.VRAMMB, GPU: "0",
				Priority: "batch", TTLSeconds: 60, ExpiresAt: time.Now().Add(time.Minute),
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/leases/lse_remote/renew":
			mu.Lock()
			renewedID = "lse_remote"
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(lease.Lease{ID: "lse_remote", VRAMMB: 1000, GPU: "0"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/leases/lse_remote":
			mu.Lock()
			deletedID = "lse_remote"
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(lease.Lease{ID: "lse_remote"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/leases":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"object": "list",
				"data":   []lease.Lease{{ID: "lse_remote", VRAMMB: 1000, GPU: "0"}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer agent.Close()
	registry := cluster.NewRegistry(30 * time.Second)
	if err := registry.Heartbeat(cluster.Node{
		NodeID: "node-a", GPUVendor: "nvidia", GPUAvailable: true,
		VRAMTotalMB: 20470, VRAMFreeMB: 20000,
		GPUs:     []telemetry.GPUDevice{{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20000}},
		Labels:   map[string]string{"gpu.vendor": "nvidia"},
		Models:   map[string]string{"m": string(driver.StateUnloaded)},
		Endpoint: agent.URL,
	}); err != nil {
		t.Fatal(err)
	}
	_, _, srv := newProxyHarness(t, Options{
		Registry: registry, Leases: nil, CentralOnly: true,
	})
	// POST /v1/leases forwarded to node agent.
	resp, err := http.Post(srv.URL+"/v1/leases", "application/json",
		strings.NewReader(`{"vram_mb":1000,"gpu":"0","node_selector":{"gpu.vendor":"nvidia"},"priority":"batch","holder":"job"}`))
	if err != nil {
		t.Fatal(err)
	}
	var created lease.Lease
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || created.ID != "lse_remote" {
		t.Fatalf("create status=%d lease=%+v", resp.StatusCode, created)
	}
	// renew routed to same agent.
	resp, err = http.Post(srv.URL+"/v1/leases/lse_remote/renew", "application/json", strings.NewReader(`{"ttl":"2m"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("renew status = %d", resp.StatusCode)
	}
	mu.Lock()
	if renewedID != "lse_remote" {
		t.Fatal("renew was not forwarded to agent")
	}
	mu.Unlock()
	// list includes remote lease.
	resp, err = http.Get(srv.URL + "/v1/leases")
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Data []lease.Lease `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	if len(list.Data) != 1 || list.Data[0].ID != "lse_remote" {
		t.Fatalf("lease list = %+v", list.Data)
	}
	// DELETE forwarded and forgotten.
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/v1/leases/lse_remote", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete status = %d", resp.StatusCode)
	}
	mu.Lock()
	if deletedID != "lse_remote" {
		t.Fatal("delete was not forwarded to agent")
	}
	mu.Unlock()
}

func TestProxyRemoteFailoverToSecondNode(t *testing.T) {
	// Reserve an unused port and close it so the top-scored node is dead.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	var healthyHits int
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		healthyHits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"node":"healthy"}`))
	}))
	defer healthy.Close()

	registry := cluster.NewRegistry(30 * time.Second)
	mkNode := func(id, endpoint, state string) cluster.Node {
		return cluster.Node{
			NodeID: id, GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 24576, VRAMFreeMB: 20000,
			Labels:   map[string]string{"gpu.vendor": "nvidia"},
			Models:   map[string]string{"remote-m": state},
			Endpoint: endpoint,
		}
	}
	// Dead node has model Active (+100) so it outranks the healthy Unloaded node.
	_ = registry.Heartbeat(mkNode("node-dead", "http://"+deadAddr, string(driver.StateActive)))
	_ = registry.Heartbeat(mkNode("node-healthy", healthy.URL, string(driver.StateUnloaded)))

	_, _, srv := newProxyHarness(t, Options{Registry: registry})
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"remote-m","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s, want 200 via failover", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "healthy") || healthyHits != 1 {
		t.Fatalf("failover did not hit healthy node (hits=%d body=%s)", healthyHits, body)
	}
}

func TestProxyAdminModelControls(t *testing.T) {
	mock := newMockDriver(t, "adm", driver.MockOptions{})
	mgr, _, srv := newProxyHarness(t, Options{}, manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})

	post := func(path, body string) (*http.Response, map[string]any) {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, _ := http.NewRequest(http.MethodPost, srv.URL+path, r)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		resp.Body.Close()
		return resp, out
	}
	// wake
	resp, _ := post("/api/v1/models/adm/wake", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("wake status = %d", resp.StatusCode)
	}
	snap, _ := mgr.ModelSnapshot("adm")
	if snap.State != driver.StateActive || snap.InFlight != 0 {
		t.Fatalf("after wake: state=%s inFlight=%d", snap.State, snap.InFlight)
	}
	// sleep level 2
	resp, _ = post("/api/v1/models/adm/sleep", `{"level":2}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sleep status = %d", resp.StatusCode)
	}
	snap, _ = mgr.ModelSnapshot("adm")
	if snap.State != driver.StateSleepingL2 {
		t.Fatalf("after sleep state = %s, want SleepingL2", snap.State)
	}
	// wake again, then hold in-flight and assert unload returns 409.
	resp, _ = post("/api/v1/models/adm/wake", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second wake status = %d", resp.StatusCode)
	}
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "adm", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	resp, _ = post("/api/v1/models/adm/unload", "")
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("unload while in-flight status = %d, want 409", resp.StatusCode)
	}
	_ = mgr.Release("adm")
	resp, _ = post("/api/v1/models/adm/unload", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unload status = %d", resp.StatusCode)
	}
	snap, _ = mgr.ModelSnapshot("adm")
	if snap.State != driver.StateUnloaded {
		t.Fatalf("after unload state = %s", snap.State)
	}
}

func TestProxyBackendAPIKeyInjectionAndStrip(t *testing.T) {
	var mu sync.Mutex
	seenAuth := map[string]string{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&payload)
		mu.Lock()
		seenAuth[payload.Model] = r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer backend.Close()

	keyed, _ := driver.NewPinnedDriver(driver.PinnedOptions{ID: "pinned-key", Endpoint: backend.URL, VRAMRequiredMB: 1024})
	nokey, _ := driver.NewPinnedDriver(driver.PinnedOptions{ID: "pinned-nokey", Endpoint: backend.URL, VRAMRequiredMB: 1024})
	_, _, srv := newProxyHarness(t, Options{
		ModelAPIKey: map[string]string{"pinned-key": "gaming-key"},
	},
		manager.ModelOptions{Driver: keyed, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: nokey, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)

	do := func(model string) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"`+model+`","messages":[]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer vramsched-client-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d", model, resp.StatusCode)
		}
	}
	do("pinned-key")
	do("pinned-nokey")
	mu.Lock()
	defer mu.Unlock()
	if got := seenAuth["pinned-key"]; got != "Bearer gaming-key" {
		t.Fatalf("keyed backend Authorization = %q, want Bearer gaming-key", got)
	}
	if got := seenAuth["pinned-nokey"]; got != "" {
		t.Fatalf("no-key backend received Authorization = %q, want empty (must not leak client token)", got)
	}
}
