package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/obs"
)

type routeErrorContract struct {
	status int
	typ    string
	code   string
}

func routeJSONErrorContract(t *testing.T, status int, body []byte) routeErrorContract {
	t.Helper()
	var envelope struct {
		Error struct {
			Type string `json:"type"`
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decode JSON error: %v; body=%s", err, body)
	}
	return routeErrorContract{status: status, typ: envelope.Error.Type, code: envelope.Error.Code}
}

func routeSSEErrorContract(t *testing.T, status int, body []byte) routeErrorContract {
	t.Helper()
	if status != http.StatusOK {
		t.Fatalf("committed SSE status = %d, want 200; body=%s", status, body)
	}
	frames := parseSSEErrorPayloads(t, string(body))
	if len(frames) != 1 {
		t.Fatalf("SSE error frames = %d, want 1; body=%s", len(frames), body)
	}
	if !strings.HasSuffix(string(body), sseDoneFrame) {
		t.Fatalf("SSE error missing terminal [DONE]: %q", body)
	}
	return routeErrorContract{status: status, typ: frames[0].Error.Type, code: frames[0].Error.Code}
}

func assertSameRouteErrorContract(t *testing.T, direct, strict routeErrorContract) {
	t.Helper()
	if direct != strict {
		t.Fatalf("direct and strict error contracts differ: direct=%+v strict=%+v", direct, strict)
	}
}

func routeStrictOptions(model string) Options {
	return Options{Routes: map[string]RouteConfig{
		"route:strict": {Target: model},
	}}
}

func routeUnusedEndpoint(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "http://" + ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return endpoint
}

func routePost(t *testing.T, srvURL, model string, stream bool) (int, []byte) {
	t.Helper()
	body := "{\"model\":" + strconvQuote(model) + ",\"messages\":[]}"
	if stream {
		body = "{\"model\":" + strconvQuote(model) + ",\"stream\":true,\"messages\":[]}"
	}
	resp, err := http.Post(srvURL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", model, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s response: %v", model, err)
	}
	return resp.StatusCode, data
}

func strconvQuote(s string) string {
	data, _ := json.Marshal(s)
	return string(data)
}

func TestRouteRegressionStrictJSONMatchesDirectErrors(t *testing.T) {
	t.Run("acquire", func(t *testing.T) {
		const model = "strict-acquire"
		directDriver := newMockDriver(t, model, driver.MockOptions{})
		strictDriver := newMockDriver(t, model, driver.MockOptions{})
		directMgr, _, directSrv := newProxyHarness(t, Options{},
			manager.ModelOptions{Driver: directDriver, IdleTTL: time.Minute, StartupTimeout: time.Second})
		strictMgr, _, strictSrv := newProxyHarness(t, routeStrictOptions(model),
			manager.ModelOptions{Driver: strictDriver, IdleTTL: time.Minute, StartupTimeout: time.Second})
		directMgr.SetAdmitter(rejectRouteAdmitter{model: true})
		strictMgr.SetAdmitter(rejectRouteAdmitter{model: true})

		directStatus, directBody := routePost(t, directSrv.URL, model, false)
		strictStatus, strictBody := routePost(t, strictSrv.URL, "route:strict", false)
		assertSameRouteErrorContract(t,
			routeJSONErrorContract(t, directStatus, directBody),
			routeJSONErrorContract(t, strictStatus, strictBody))
	})

	t.Run("upstream transport", func(t *testing.T) {
		const model = "strict-upstream"
		directDriver := &slowWakeDriver{id: model, endpoint: routeUnusedEndpoint(t)}
		strictDriver := &slowWakeDriver{id: model, endpoint: routeUnusedEndpoint(t)}
		_, _, directSrv := newProxyHarness(t, Options{},
			manager.ModelOptions{Driver: directDriver, IdleTTL: time.Minute, StartupTimeout: time.Second})
		_, _, strictSrv := newProxyHarness(t, routeStrictOptions(model),
			manager.ModelOptions{Driver: strictDriver, IdleTTL: time.Minute, StartupTimeout: time.Second})

		directStatus, directBody := routePost(t, directSrv.URL, model, false)
		strictStatus, strictBody := routePost(t, strictSrv.URL, "route:strict", false)
		directContract := routeJSONErrorContract(t, directStatus, directBody)
		strictContract := routeJSONErrorContract(t, strictStatus, strictBody)
		assertSameRouteErrorContract(t, directContract, strictContract)
		if directContract.status != http.StatusBadGateway || directContract.typ != "bad_gateway" || directContract.code != "bad_gateway" {
			t.Fatalf("transport error contract = %+v, want 502 bad_gateway", directContract)
		}
	})
}

func TestRouteRegressionStrictCommittedSSEMatchesDirectErrors(t *testing.T) {
	t.Run("acquire", func(t *testing.T) {
		const model = "strict-sse-acquire"
		directDriver := newMockDriver(t, model, driver.MockOptions{WakeDelay: 40 * time.Millisecond})
		strictDriver := newMockDriver(t, model, driver.MockOptions{WakeDelay: 40 * time.Millisecond})
		directMgr, _, directSrv := newProxyHarness(t, Options{SSEKeepaliveInterval: 5 * time.Millisecond},
			manager.ModelOptions{Driver: directDriver, IdleTTL: time.Minute, StartupTimeout: 50 * time.Millisecond})
		strictOpts := routeStrictOptions(model)
		strictOpts.SSEKeepaliveInterval = 5 * time.Millisecond
		strictMgr, _, strictSrv := newProxyHarness(t, strictOpts,
			manager.ModelOptions{Driver: strictDriver, IdleTTL: time.Minute, StartupTimeout: 50 * time.Millisecond})
		strictMgr.SetAdmitter(rejectRouteAdmitter{model: true})
		directMgr.SetAdmitter(rejectRouteAdmitter{model: true})
		directStatus, directBody := routePost(t, directSrv.URL, model, true)
		strictStatus, strictBody := routePost(t, strictSrv.URL, "route:strict", true)
		assertSameRouteErrorContract(t,
			routeSSEErrorContract(t, directStatus, directBody),
			routeSSEErrorContract(t, strictStatus, strictBody))
	})

	t.Run("upstream transport", func(t *testing.T) {
		const model = "strict-sse-upstream"
		directDriver := &slowWakeDriver{id: model, endpoint: routeUnusedEndpoint(t), wakeDelay: 30 * time.Millisecond}
		strictDriver := &slowWakeDriver{id: model, endpoint: routeUnusedEndpoint(t), wakeDelay: 30 * time.Millisecond}
		directOpts := Options{SSEKeepaliveInterval: 5 * time.Millisecond}
		strictOpts := routeStrictOptions(model)
		strictOpts.SSEKeepaliveInterval = 5 * time.Millisecond
		_, _, directSrv := newProxyHarness(t, directOpts,
			manager.ModelOptions{Driver: directDriver, IdleTTL: time.Minute, StartupTimeout: time.Second})
		_, _, strictSrv := newProxyHarness(t, strictOpts,
			manager.ModelOptions{Driver: strictDriver, IdleTTL: time.Minute, StartupTimeout: time.Second})

		directStatus, directBody := routePost(t, directSrv.URL, model, true)
		strictStatus, strictBody := routePost(t, strictSrv.URL, "route:strict", true)
		directContract := routeSSEErrorContract(t, directStatus, directBody)
		strictContract := routeSSEErrorContract(t, strictStatus, strictBody)
		assertSameRouteErrorContract(t, directContract, strictContract)
		if directContract.typ != "upstream_error" || directContract.code != "bad_gateway" {
			t.Fatalf("SSE transport error contract = %+v, want upstream_error/bad_gateway", directContract)
		}
	})
}

func TestRouteRegressionForwardRoutedSSEReleasesExactlyOnceOnCancellation(t *testing.T) {
	const model = "strict-sse-cancel"
	mock := newMockDriver(t, model, driver.MockOptions{})
	mgr, p, _ := newProxyHarness(t, Options{},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, model, manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Acquire(ctx, model, manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	if snap, _ := mgr.ModelSnapshot(model); snap.InFlight != 2 {
		t.Fatalf("initial in-flight = %d, want 2", snap.InFlight)
	}

	reqCtx, cancel := context.WithCancel(ctx)
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"route:strict","stream":true,"messages":[]}`)).WithContext(reqCtx)
	rec := httptest.NewRecorder()
	failures := []routeAttemptFailure{}
	failed := map[string]bool{}
	metricModel, retry := p.forwardRoutedSSE(rec, req, routeCandidate{identifier: model, wakeOnDemand: true}, model, "http://127.0.0.1:1", p.loadConfigMaps(), &failures, failed)
	if metricModel != "" || retry {
		t.Fatalf("forwardRoutedSSE = (%q, %v), want (empty, false)", metricModel, retry)
	}
	if snap, _ := mgr.ModelSnapshot(model); snap.InFlight != 1 {
		t.Fatalf("in-flight after cancelled forward = %d, want exactly one release from 2", snap.InFlight)
	}
	if err := mgr.Release(model); err != nil {
		t.Fatal(err)
	}
	if snap, _ := mgr.ModelSnapshot(model); snap.InFlight != 0 {
		t.Fatalf("in-flight after cleanup = %d, want 0", snap.InFlight)
	}
}

type routeRegressionFailWriter struct{ header http.Header }

func (w *routeRegressionFailWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *routeRegressionFailWriter) Write([]byte) (int, error) {
	return 0, errors.New("keepalive write failed")
}

func (w *routeRegressionFailWriter) WriteHeader(int) {}

func TestRouteRegressionAcquireRoutedSSEKeepaliveFailureReleases(t *testing.T) {
	const model = "route-sse-keepalive-failure"
	mock := newMockDriver(t, model, driver.MockOptions{WakeDelay: 100 * time.Millisecond})
	mgr, p, _ := newProxyHarness(t, Options{},
		manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	endpoint, err := p.acquireRoutedSSE(context.Background(), &routeRegressionFailWriter{}, req, model, manager.PriorityAPI, ticker)
	if endpoint != "" || !errors.Is(err, errRoutedSSEAttemptAborted) {
		t.Fatalf("acquireRoutedSSE = (%q, %v), want aborted with no endpoint", endpoint, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		snap, _ := mgr.ModelSnapshot(model)
		if snap.InFlight == 0 && snap.Queued == 0 && snap.State != driver.StateStarting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("keepalive failure leaked acquisition state: %+v", snap)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRouteRegressionSSEDisconnectMidWakeCancelsAndReleases(t *testing.T) {
	const model = "route-sse-disconnect"
	mock := newMockDriver(t, model, driver.MockOptions{WakeDelay: 200 * time.Millisecond})
	opts := routeStrictOptions(model)
	opts.SSEKeepaliveInterval = 25 * time.Millisecond
	mgr, px, _ := newProxyHarness(t, opts,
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
	defer cancel()
	body := `{"model":"route:strict","stream":true,"messages":[]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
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
		snap, _ := mgr.ModelSnapshot(model)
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
	time.Sleep(250 * time.Millisecond)
	snap, _ := mgr.ModelSnapshot(model)
	if snap.InFlight != 0 || snap.Queued != 0 {
		t.Fatalf("leaked counters after disconnect: inFlight=%d queued=%d", snap.InFlight, snap.Queued)
	}

	resp2, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, readErr := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), "data: [DONE]") {
		t.Fatalf("follow-up routed stream failed: status=%d body=%s", resp2.StatusCode, bodyBytes)
	}
}

func TestRouteRegressionMultipartContract(t *testing.T) {
	const model = "strict-multipart"
	newBackend := func(t *testing.T) *httptest.Server {
		t.Helper()
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{\"model\":"+strconvQuote(r.FormValue("model"))+"}")
		}))
	}
	newPinned := func(t *testing.T, endpoint string) *driver.PinnedDriver {
		t.Helper()
		d, err := driver.NewPinnedDriver(driver.PinnedOptions{ID: model, Endpoint: endpoint})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	postMultipart := func(t *testing.T, srvURL, modelID string) (int, []byte) {
		t.Helper()
		var body strings.Builder
		writer := multipartNewWriter(&body)
		_ = writer.WriteField("model", modelID)
		part, err := writer.CreateFormFile("file", "a.wav")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = part.Write([]byte("audio"))
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, srvURL+"/v1/audio/transcriptions", strings.NewReader(body.String()))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", writer.FormDataContentType())
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, data
	}

	t.Run("strict target uses direct path", func(t *testing.T) {
		backend := newBackend(t)
		defer backend.Close()
		_, _, srv := newProxyHarness(t, routeStrictOptions(model),
			manager.ModelOptions{Driver: newPinned(t, backend.URL), IdleTTL: time.Minute, StartupTimeout: time.Second})
		status, body := postMultipart(t, srv.URL, "route:strict")
		if status != http.StatusOK || !strings.Contains(string(body), model) {
			t.Fatalf("strict multipart status=%d body=%s", status, body)
		}
	})

	t.Run("auto and fallback reject replay", func(t *testing.T) {
		backend := newBackend(t)
		defer backend.Close()
		opts := routeTestOptions()
		_, _, srv := newProxyHarness(t, opts,
			manager.ModelOptions{Driver: newPinned(t, backend.URL), IdleTTL: time.Minute, StartupTimeout: time.Second})
		for _, route := range []string{"route:auto", "route:nitro"} {
			status, body := postMultipart(t, srv.URL, route)
			contract := routeJSONErrorContract(t, status, body)
			if status != http.StatusServiceUnavailable || contract.code != "route_multipart_unsupported" {
				t.Fatalf("%s multipart status=%d contract=%+v body=%s", route, status, contract, body)
			}
		}
	})
}

func multipartNewWriter(body *strings.Builder) *multipart.Writer {
	return multipart.NewWriter(body)
}

type routeRegressionRoundTripFunc func(*http.Request) (*http.Response, error)

func (f routeRegressionRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func routeRegressionMetrics(t *testing.T, srvURL string) string {
	t.Helper()
	resp, err := http.Get(srvURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d body = %s", resp.StatusCode, data)
	}
	return string(data)
}

func TestRouteRegressionMetricLabels(t *testing.T) {
	t.Run("success uses canonical model", func(t *testing.T) {
		const model = "route-metric-success"
		metrics := obs.NewMetrics()
		opts := routeStrictOptions(model)
		opts.Metrics = metrics
		mock := newMockDriver(t, model, driver.MockOptions{})
		_, _, srv := newProxyHarness(t, opts,
			manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})

		status, body := routePost(t, srv.URL, "route:strict", false)
		if status != http.StatusOK {
			t.Fatalf("status = %d body = %s", status, body)
		}
		got := routeRegressionMetrics(t, srv.URL)
		want := "scheduler_requests_total{model=\"" + model + "\",priority=\"api\",status=\"200\"} 1"
		if !strings.Contains(got, want) {
			t.Fatalf("missing canonical request metric %q; metrics = %s", want, got)
		}
		if strings.Contains(got, "scheduler_requests_total{model=\"route:strict\"") {
			t.Fatalf("successful route used route ID metric label; metrics = %s", got)
		}
	})

	t.Run("failure uses client route ID", func(t *testing.T) {
		const model = "route-metric-failure"
		metrics := obs.NewMetrics()
		opts := routeStrictOptions(model)
		opts.Metrics = metrics
		mock := newMockDriver(t, model, driver.MockOptions{})
		mgr, _, srv := newProxyHarness(t, opts,
			manager.ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})
		mgr.SetAdmitter(rejectRouteAdmitter{model: true})

		status, body := routePost(t, srv.URL, "route:strict", false)
		if status == http.StatusOK {
			t.Fatalf("failed route unexpectedly succeeded: %s", body)
		}
		got := routeRegressionMetrics(t, srv.URL)
		want := "scheduler_requests_total{model=\"route:strict\",priority=\"api\",status=\"" + strconv.Itoa(status) + "\"} 1"
		if !strings.Contains(got, want) {
			t.Fatalf("missing route request metric %q; metrics = %s", want, got)
		}
		if strings.Contains(got, "scheduler_requests_total{model=\""+model+"\"") {
			t.Fatalf("failed route used canonical metric label; metrics = %s", got)
		}
	})
}

func TestRouteRegressionRemoteFailureFallsThroughToLocal(t *testing.T) {
	const remoteModel = "route-remote-unavailable"
	const localModel = "route-remote-local"
	local := newMockDriver(t, localModel, driver.MockOptions{})
	registry := cluster.NewRegistry(30 * time.Second)
	if err := registry.Heartbeat(cluster.Node{
		NodeID: "remote-dead", GPUVendor: "nvidia", GPUAvailable: true,
		VRAMTotalMB: 24576, VRAMFreeMB: 20000,
		Labels:   map[string]string{"gpu.vendor": "nvidia"},
		Models:   map[string]string{remoteModel: string(driver.StateActive)},
		Endpoint: "http://remote.invalid",
	}); err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Registry: registry,
		Routes: map[string]RouteConfig{
			"route:auto": {Candidates: []string{remoteModel, localModel}},
		},
	}
	_, p, srv := newProxyHarness(t, opts,
		manager.ModelOptions{Driver: local, IdleTTL: time.Minute, StartupTimeout: time.Second})
	baseTransport := p.transport
	var remoteCalls atomic.Int32
	p.transport = routeRegressionRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "remote.invalid" {
			remoteCalls.Add(1)
			return nil, errors.New("forced remote transport failure")
		}
		return baseTransport.RoundTrip(req)
	})

	status, body := routePost(t, srv.URL, "route:auto", false)
	if status != http.StatusOK {
		t.Fatalf("status = %d body = %s", status, body)
	}
	if got := remoteCalls.Load(); got != 1 {
		t.Fatalf("remote attempts = %d, want 1; body = %s", got, body)
	}
	obj := decodeRouteObject(t, body)
	if obj["model"] != localModel {
		t.Fatalf("serving model = %v, want %s; body = %s", obj["model"], localModel, body)
	}
}

func routeModeRegressionHarness(t *testing.T) (*manager.Manager, *Proxy, *httptest.Server) {
	t.Helper()
	active := newMockDriver(t, "route-mode-active", driver.MockOptions{})
	other := newMockDriver(t, "route-mode-other", driver.MockOptions{})
	fallback := newMockDriver(t, "route-mode-fallback", driver.MockOptions{})
	return newProxyHarness(t, Options{
		Modes: []ModeDef{{
			Name: "route-lane", Alias: "route-lane-alias", Default: "active",
			Options: map[string]string{"active": "route-mode-active", "other": "route-mode-other"},
		}},
		Routes: map[string]RouteConfig{
			"route:mode":       {Target: "route-lane"},
			"route:mode-alias": {Target: "route-lane-alias"},
			"route:auto":       {Candidates: []string{"route-lane", "route-mode-fallback"}},
		},
	},
		manager.ModelOptions{Driver: active, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: other, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: fallback, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
}

func TestRouteRegressionModeCandidates(t *testing.T) {
	t.Run("identifier alias and auto", func(t *testing.T) {
		mgr, _, srv := routeModeRegressionHarness(t)
		for _, route := range []string{"route:mode", "route:mode-alias", "route:auto"} {
			status, body := routePost(t, srv.URL, route, false)
			if status != http.StatusOK || !strings.Contains(string(body), "route-mode-active") {
				t.Fatalf("%s status = %d body = %s, want active mode model", route, status, body)
			}
		}
		for _, model := range []string{"route-mode-other", "route-mode-fallback"} {
			if snap, _ := mgr.ModelSnapshot(model); snap.State != driver.StateUnloaded {
				t.Fatalf("%s state = %s, want Unloaded", model, snap.State)
			}
		}
	})

	t.Run("off strict error and auto fallthrough", func(t *testing.T) {
		_, _, srv := routeModeRegressionHarness(t)
		resp, err := http.Post(srv.URL+"/api/v1/modes/route-lane", "application/json", strings.NewReader("{\"option\":\"off\"}"))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("mode off status = %d", resp.StatusCode)
		}

		status, body := routePost(t, srv.URL, "route:mode", false)
		contract := routeJSONErrorContract(t, status, body)
		if status != http.StatusServiceUnavailable || contract.code != "mode_off" {
			t.Fatalf("strict off contract = %+v body = %s", contract, body)
		}
		status, body = routePost(t, srv.URL, "route:auto", false)
		if status != http.StatusOK || !strings.Contains(string(body), "route-mode-fallback") {
			t.Fatalf("auto off fallthrough status = %d body = %s", status, body)
		}
	})

	t.Run("switching strict error", func(t *testing.T) {
		_, p, srv := routeModeRegressionHarness(t)
		p.modeMu.Lock()
		me := p.modes["route-lane"]
		if me == nil {
			p.modeMu.Unlock()
			t.Fatal("mode not initialized")
		}
		me.switching = true
		me.switchingTo = "other"
		me.switchingSince = time.Now()
		p.modeMu.Unlock()
		defer func() {
			p.modeMu.Lock()
			me.switching = false
			me.switchingTo = ""
			me.switchingSince = time.Time{}
			p.modeMu.Unlock()
		}()

		status, body := routePost(t, srv.URL, "route:mode", false)
		contract := routeJSONErrorContract(t, status, body)
		if status != http.StatusServiceUnavailable || contract.code != "mode_switching" {
			t.Fatalf("strict switching contract = %+v body = %s", contract, body)
		}
	})
}
