package obs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHTTPMiddlewareExtractsTraceparent(t *testing.T) {
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	var got string
	h := HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = TraceID(r.Context())
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got != traceID {
		t.Fatalf("trace id = %q, want %q", got, traceID)
	}
}

func TestInitOTelExportsToOTLPEndpoint(t *testing.T) {
	received := make(chan *http.Request, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		received <- r.Clone(context.Background())
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	shutdown, err := InitOTel(context.Background(), OTelOptions{
		ServiceName: "vramsched-test",
		Endpoint:    srv.URL + "/api/public/otel/v1/traces",
		Headers:     map[string]string{"Authorization": "Basic dGVzdDp0ZXN0"},
	})
	if err != nil {
		t.Fatalf("InitOTel: %v", err)
	}
	_, span := otel.Tracer("test").Start(context.Background(), "test-span")
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case req := <-received:
		if req.URL.Path != "/api/public/otel/v1/traces" {
			t.Errorf("path = %q", req.URL.Path)
		}
		if got := req.Header.Get("Authorization"); got != "Basic dGVzdDp0ZXN0" {
			t.Errorf("Authorization = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OTLP exporter did not send a trace")
	}
}

func TestMetricsHandler(t *testing.T) {
	m := NewMetrics()
	m.IncEviction("m1", "SleepingL1")
	m.ObserveSwap("m1", "wake", 0.5)
	m.ObserveQueueWait("m1", "api", 0.1)
	h := m.Handler(func() []ModelState {
		return []ModelState{{Model: "m1", State: "Active"}, {Model: "m2", State: "SleepingL1"}}
	}, func() int { return 2 })
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body, _ := io.ReadAll(rec.Body)
	text := string(body)
	for _, want := range []string{
		`scheduler_model_state{model="m1",state="Active"} 1`,
		`scheduler_model_state{model="m2",state="SleepingL1"} 1`,
		"scheduler_active_leases 2",
		"scheduler_evictions_total",
		"scheduler_queue_wait_seconds",
		"scheduler_swap_duration_seconds",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %q\n%s", want, text)
		}
	}
	m.IncEviction("m1", "SleepingL1")
	m.ObserveSwap("m1", "wake", 0.5)
	m.ObserveQueueWait("m1", "api", 0.1)
}

func TestMetricsConcurrentScrapesRaceFreeAndExtended(t *testing.T) {
	m := NewMetrics()
	m.ObserveSwap("m1", "wake", 0.2)
	m.ObserveQueueWait("m1", "api", 0.1)
	m.ObserveRequest("m1", "api", 200)

	var mu sync.Mutex
	state := "Unloaded"
	m.SetSnapshotSource(func() SnapshotSources {
		mu.Lock()
		st := state
		mu.Unlock()
		return SnapshotSources{
			Models: []ModelMetrics{
				{Model: "m1", State: st, InFlight: 2, Queued: 1},
			},
			ActiveLeases:   1,
			ReservedVRAMMB: 4096,
			GPUs: []GPUMetrics{
				{GPU: "0", Vendor: "nvidia", TotalMB: 20470, UsedMB: 3000, FreeMB: 17470},
			},
			RAMAvailableMB: 16000,
		}
	})
	h := m.HandlerWithSnapshot(func() SnapshotSources {
		mu.Lock()
		st := state
		mu.Unlock()
		return SnapshotSources{
			Models:         []ModelMetrics{{Model: "m1", State: st, InFlight: 2, Queued: 1}},
			ActiveLeases:   1,
			ReservedVRAMMB: 4096,
			GPUs:           []GPUMetrics{{GPU: "0", Vendor: "nvidia", TotalMB: 20470, UsedMB: 3000, FreeMB: 17470}},
			RAMAvailableMB: 16000,
		}
	})

	const scrapes = 16
	results := make(chan string, scrapes)
	var wg sync.WaitGroup
	for i := 0; i < scrapes; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			mu.Lock()
			if i%2 == 0 {
				state = "Active"
			} else {
				state = "SleepingL1"
			}
			mu.Unlock()
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			results <- rec.Body.String()
		}(i)
	}
	wg.Wait()
	close(results)
	var sample string
	for body := range results {
		if !strings.Contains(body, "scheduler_model_state") {
			t.Fatalf("scrape missing scheduler_model_state:\n%s", body)
		}
		sample = body
	}
	for _, want := range []string{
		"scheduler_model_state",
		"scheduler_model_in_flight",
		"scheduler_model_queued",
		"scheduler_vram_free_mb",
		"scheduler_ram_available_mb",
		"scheduler_lease_reserved_vram_mb",
		`scheduler_requests_total{model="m1",priority="api",status="200"} 1`,
		`le="180"`,
	} {
		if !strings.Contains(sample, want) {
			t.Errorf("metrics missing %q\n%s", want, sample)
		}
	}
}

func TestHTTPMiddlewareRecordsStatusAndPreservesFlusher(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(old)

	var hadFlusher bool
	h := HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hadFlusher = w.(http.Flusher)
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("Flush through middleware failed: %v", err)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if !hadFlusher {
		t.Fatal("middleware ResponseWriter did not preserve http.Flusher")
	}
	spans := sr.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Status().Code != codes.Error {
		t.Fatalf("span status = %v, want Error", span.Status())
	}
	foundStatus := false
	for _, kv := range span.Attributes() {
		if kv.Key == "http.status_code" && kv.Value.AsInt64() == 503 {
			foundStatus = true
		}
	}
	if !foundStatus {
		t.Fatalf("span attributes missing http.status_code=503: %+v", span.Attributes())
	}
}
