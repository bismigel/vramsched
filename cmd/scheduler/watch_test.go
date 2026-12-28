package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/telemetry"
)

func sampleWatchData() watchData {
	start := time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)
	now := start.Add(4200 * time.Millisecond)
	elapsed := 4.2
	eta := 1.0
	return watchData{
		URL:      "http://127.0.0.1:8080",
		Now:      now,
		Demo:     true,
		StatusOK: true,
		Models: []manager.ModelSnapshot{
			{ID: "demo-small", State: driver.StateActive, GPU: "0", VRAMRequiredMB: 2048, InFlight: 1},
			{ID: "demo-large", State: driver.StateStarting, GPU: "0", VRAMRequiredMB: 6144, Queued: 2,
				Transition: "wake", TransitionPhase: "starting", TransitionPhaseStartedAt: &start},
		},
		TelemetryOK: true,
		Telemetry: telemetry.Snapshot{
			GPUs:           []telemetry.GPUDevice{{Index: 0, Name: "RTX A4500", VRAMTotalMB: 20480, VRAMUsedMB: 12288}},
			MemTotalMB:     64000,
			MemAvailableMB: 22000,
		},
		ModesOK: true,
		Modes: []watchMode{{
			Name: "demo", Alias: "local-demo", ActiveOption: "small",
			Switching: true, SwitchingTo: "large", SwitchingPhase: "starting",
			ElapsedSeconds: &elapsed, ETASeconds: &eta,
		}},
		LeasesOK: true,
		Leases: []lease.Lease{
			{ID: "lease-abc", GPU: "0", VRAMMB: 4096, ExpiresAt: time.Date(2026, 1, 2, 3, 9, 0, 0, time.UTC)},
		},
	}
}

func TestRenderWatchContent(t *testing.T) {
	var b strings.Builder
	renderWatch(&b, sampleWatchData(), false, false)
	out := b.String()

	wants := []string{
		"http://127.0.0.1:8080", "03:04:04", "[demo]",
		"RTX A4500", "████", "░░", "▒", "leases 4096 MB",
		"RAM", "22000/64000 MB available",
		"demo-small", "Active", "demo-large", "Starting", "wake/starting", "4.2s",
		"MODE demo → small (local-demo)", "switching→large", "phase=starting", "eta=1s",
		"LEASES lease-abc gpu0 4096MB expires",
	}
	for _, want := range wants {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}
	}
	if strings.Contains(out, "\x1b") {
		t.Errorf("non-tty output contains ANSI escapes: %q", out)
	}
	// GPU bar must be exactly 20 cells.
	gpuLine := ""
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "GPU 0 ") {
			gpuLine = line
			break
		}
	}
	if gpuLine == "" {
		t.Fatal("missing GPU line")
	}
	cells := strings.Count(gpuLine, "█") + strings.Count(gpuLine, "▒") + strings.Count(gpuLine, "░")
	if cells != 20 {
		t.Errorf("GPU bar has %d cells, want 20: %q", cells, gpuLine)
	}
}

func TestRenderWatchColorAndTTY(t *testing.T) {
	data := sampleWatchData()

	var nonTTY strings.Builder
	renderWatch(&nonTTY, data, false, true)
	if strings.Contains(nonTTY.String(), "\x1b") {
		t.Errorf("non-tty color request emitted ANSI: %q", nonTTY.String())
	}

	var tty strings.Builder
	renderWatch(&tty, data, true, true)
	out := tty.String()
	if !strings.HasPrefix(out, ansiHomeClear) {
		t.Errorf("tty output does not start with home+clear: %q", out[:min(20, len(out))])
	}
	if !strings.Contains(out, ansiGreen) {
		t.Errorf("tty color output missing green for Active: %q", out)
	}
	if !strings.Contains(out, ansiYellow) {
		t.Errorf("tty color output missing yellow for Starting: %q", out)
	}

	t.Setenv("NO_COLOR", "1")
	var noColor strings.Builder
	renderWatch(&noColor, data, true, true)
	nc := noColor.String()
	if !strings.HasPrefix(nc, ansiHomeClear) {
		t.Errorf("NO_COLOR tty output should still redraw with home+clear: %q", nc)
	}
	rest := strings.TrimPrefix(nc, ansiHomeClear)
	if strings.Contains(rest, "\x1b[") {
		t.Errorf("NO_COLOR output contains color escapes: %q", nc)
	}

	data.Auth = true
	data.Error = []string{"/debug/telemetry: HTTP 500: boom"}
	var errs strings.Builder
	renderWatch(&errs, data, false, false)
	if !strings.Contains(errs.String(), "ERROR: /debug/telemetry: HTTP 500: boom") ||
		!strings.Contains(errs.String(), "admin token required (--token / VRAMSCHED_ADMIN_TOKEN)") {
		t.Errorf("error lines missing: %q", errs.String())
	}
}

func TestRenderWatchZeroTotal(t *testing.T) {
	data := watchData{
		URL:         "http://127.0.0.1:8080",
		Now:         time.Unix(0, 0),
		StatusOK:    true,
		TelemetryOK: true,
		Telemetry: telemetry.Snapshot{
			GPUs:       []telemetry.GPUDevice{{Index: 0, Name: "Zero", VRAMTotalMB: 0, VRAMUsedMB: 100}},
			MemTotalMB: 0,
		},
		ModesOK:  true,
		LeasesOK: true,
	}
	var b strings.Builder
	renderWatch(&b, data, false, false)
	out := b.String()
	if !strings.Contains(out, "no telemetry") {
		t.Errorf("zero-total output missing 'no telemetry': %q", out)
	}
	if strings.Count(out, "no telemetry") < 2 {
		t.Errorf("expected no telemetry for both GPU and RAM: %q", out)
	}
	if !strings.Contains(out, strings.Repeat("░", 20)) {
		t.Errorf("zero-total bars should be 20 empty cells: %q", out)
	}
}

func TestWatchIntervalValidation(t *testing.T) {
	for _, iv := range []string{"50ms", "99ms", "0s", "-1s"} {
		err := run([]string{"status", "--watch", "--interval", iv})
		if err == nil {
			t.Fatalf("status --watch --interval %s succeeded, want exit 2", iv)
		}
		var ee *exitError
		if !errors.As(err, &ee) {
			t.Fatalf("interval %s error = %v, want *exitError", iv, err)
		}
		if ee.code != 2 {
			t.Errorf("interval %s exit code = %d, want 2", iv, ee.code)
		}
	}
}

func TestWatchFetchPartialFailure(t *testing.T) {
	var mu sync.Mutex
	missingAuth := []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.Header.Get("Authorization") != "Bearer secret" {
			missingAuth = append(missingAuth, r.URL.Path)
		}
		mu.Unlock()
		switch r.URL.Path {
		case "/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []manager.ModelSnapshot{
					{ID: "demo-small", State: driver.StateActive, GPU: "0", VRAMRequiredMB: 2048, InFlight: 1},
				},
				"demo": true,
			})
		case "/debug/telemetry":
			http.Error(w, "telemetry boom", http.StatusInternalServerError)
		case "/api/v1/modes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"object": "list",
				"data": []map[string]any{{
					"name": "demo", "alias": "local-demo", "active_option": "small",
				}},
			})
		case "/v1/leases":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"object": "list",
				"data": []lease.Lease{{
					ID: "lease-xyz", GPU: "0", VRAMMB: 4096,
					ExpiresAt: time.Date(2026, 1, 2, 3, 9, 0, 0, time.UTC),
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	data := fetchWatchData(context.Background(), srv.Client(), srv.URL, "secret")
	if !data.StatusOK || len(data.Models) != 1 {
		t.Errorf("status fetch failed: %+v", data)
	}
	if data.TelemetryOK {
		t.Error("telemetry fetch unexpectedly succeeded")
	}
	if len(data.Error) != 1 || !strings.Contains(data.Error[0], "/debug/telemetry") {
		t.Errorf("errors = %v, want one /debug/telemetry error", data.Error)
	}
	if !data.ModesOK || len(data.Modes) != 1 || data.Modes[0].Name != "demo" {
		t.Errorf("modes fetch failed: %+v", data.Modes)
	}
	if !data.LeasesOK || len(data.Leases) != 1 || data.Leases[0].ID != "lease-xyz" {
		t.Errorf("leases fetch failed: %+v", data.Leases)
	}
	mu.Lock()
	if len(missingAuth) > 0 {
		t.Errorf("requests missing bearer token: %v", missingAuth)
	}
	mu.Unlock()

	var b strings.Builder
	renderWatch(&b, data, false, false)
	out := b.String()
	if !strings.Contains(out, "Error") && !strings.Contains(out, "ERROR: /debug/telemetry") {
		t.Errorf("render missing error line: %q", out)
	}
	if !strings.Contains(out, "demo-small") || !strings.Contains(out, "lease-xyz") ||
		!strings.Contains(out, "MODE demo → small") {
		t.Errorf("render missing surviving panels: %q", out)
	}
}

func TestWatch401AndPolling(t *testing.T) {
	var statusCalls atomic.Int32
	var allCalls atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		allCalls.Add(1)
		if r.URL.Path == "/status" {
			if statusCalls.Add(1) == 2 {
				cancel()
			}
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"unauthorized","type":"auth_error"}}`))
	}))
	defer srv.Close()

	var b strings.Builder
	done := make(chan error, 1)
	go func() {
		done <- watchLoop(ctx, &b, srv.URL, "", srv.Client(), 100*time.Millisecond, false, false)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("watchLoop returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("watchLoop did not stop after cancel")
	}
	out := b.String()
	if !strings.Contains(out, "admin token required (--token / VRAMSCHED_ADMIN_TOKEN)") {
		t.Errorf("401 output missing admin token line: %q", out)
	}
	if strings.Contains(out, "ERROR:") {
		t.Errorf("401 should not also emit generic error lines: %q", out)
	}
	// Two ticks only: 4 endpoints each -> no retry storm.
	if got := allCalls.Load(); got > 8 {
		t.Errorf("401 caused %d requests for two ticks, want <= 8", got)
	}
	if got := statusCalls.Load(); got < 2 {
		t.Errorf("watch loop did not keep polling after 401: %d status calls", got)
	}
}
