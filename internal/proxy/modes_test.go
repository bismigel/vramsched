package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
)

func TestProxyModeSwitchAndAliasRouting(t *testing.T) {
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{})
	mgr, _, srv := newProxyHarness(t, Options{
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)

	// /v1/models lists the mode alias with active option/model metadata.
	resp, err := http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Data []map[string]any `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	var modeObj map[string]any
	for _, obj := range list.Data {
		if obj["id"] == "local-a4500" {
			modeObj = obj
		}
	}
	if modeObj == nil {
		t.Fatalf("/v1/models missing mode alias local-a4500: %+v", list.Data)
	}
	if modeObj["mode"] != "a4500" || modeObj["active_option"] != "qwen" || modeObj["active_model"] != "qwen-model" {
		t.Fatalf("mode object = %+v", modeObj)
	}

	// GET /v1/models/{mode alias}
	resp, err = http.Get(srv.URL + "/v1/models/local-a4500")
	if err != nil {
		t.Fatal(err)
	}
	var single map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&single)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || single["active_model"] != "qwen-model" {
		t.Fatalf("GET mode model status=%d obj=%+v", resp.StatusCode, single)
	}

	// Request through the mode alias routes to the active model and rewrites
	// the backend "model" field to the canonical model id.
	postChat := func() string {
		resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"local-a4500","messages":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("chat status = %d", resp.StatusCode)
		}
		var out struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out.Model
	}
	if got := postChat(); got != "qwen-model" {
		t.Fatalf("active request reached model %q, want qwen-model", got)
	}
	if snap, _ := mgr.ModelSnapshot("qwen-model"); snap.State != driver.StateActive {
		t.Fatalf("qwen state = %s, want Active", snap.State)
	}

	// Status endpoint.
	getStatus := func() modeStatus {
		resp, err := http.Get(srv.URL + "/api/v1/modes/a4500")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET mode status = %d", resp.StatusCode)
		}
		var st modeStatus
		if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
			t.Fatal(err)
		}
		return st
	}
	st := getStatus()
	if st.ActiveOption != "qwen" || st.ModelStates["qwen-model"].State != "Active" {
		t.Fatalf("mode status = %+v", st)
	}

	// Switch to glimmer: qwen must be evicted to Unloaded, glimmer woken.
	resp, err = http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"glimmer"}`))
	if err != nil {
		t.Fatal(err)
	}
	var switched modeStatus
	_ = json.NewDecoder(resp.Body).Decode(&switched)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("switch status = %d", resp.StatusCode)
	}
	if switched.ActiveOption != "glimmer" || switched.ActiveModel != "glimmer-model" {
		t.Fatalf("switched status = %+v", switched)
	}
	if snap, _ := mgr.ModelSnapshot("qwen-model"); snap.State != driver.StateUnloaded {
		t.Fatalf("qwen state after switch = %s, want Unloaded", snap.State)
	}
	if snap, _ := mgr.ModelSnapshot("glimmer-model"); snap.State != driver.StateActive {
		t.Fatalf("glimmer state after switch = %s, want Active", snap.State)
	}
	if got := postChat(); got != "glimmer-model" {
		t.Fatalf("request after switch reached %q, want glimmer-model", got)
	}

	// Invalid option rejected.
	resp, err = http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"nope"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid option status = %d, want 400", resp.StatusCode)
	}

	// In-flight protection refuses a switch without evicting.
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "glimmer-model", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	resp, err = http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"qwen"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("switch with in-flight status = %d, want 409", resp.StatusCode)
	}
	_ = mgr.Release("glimmer-model")
	if snap, _ := mgr.ModelSnapshot("glimmer-model"); snap.State != driver.StateActive {
		t.Fatalf("in-flight model was disturbed: %s", snap.State)
	}

	// Switch back by model id works once in-flight drained.
	resp, err = http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"model":"qwen-model"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("switch back by model status = %d", resp.StatusCode)
	}
	if snap, _ := mgr.ModelSnapshot("qwen-model"); snap.State != driver.StateActive {
		t.Fatalf("qwen state after switch back = %s", snap.State)
	}

	// Unknown mode.
	resp, err = http.Get(srv.URL + "/api/v1/modes/missing")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown mode status = %d, want 404", resp.StatusCode)
	}
}

func TestProxyModeGuardsOffKeepWarmStateFileAndDefaults(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "modes.json")

	// Capture outgoing JSON bodies to verify default_params injection.
	var lastBody atomic.Value
	var warmups atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/warmup" {
			warmups.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		b, _ := io.ReadAll(r.Body)
		lastBody.Store(string(b))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"ok","model":"custom"}`))
	}))
	defer backend.Close()

	// Use slow wake on glimmer to verify the switching gate blocks concurrent requests with 503.
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{WakeDelay: 500 * time.Millisecond})

	mgr, err := manager.NewManager(manager.ManagerOptions{
		Models: []manager.ModelOptions{
			{
				Driver:         qwen,
				IdleTTL:        20 * time.Millisecond,
				StartupTimeout: 2 * time.Second,
				Warmup: func(ctx context.Context, _ string) error {
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, backend.URL+"/warmup", nil)
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						return err
					}
					resp.Body.Close()
					return nil
				},
			},
			{Driver: glimmer, IdleTTL: 20 * time.Millisecond, StartupTimeout: 2 * time.Second},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close(context.Background()) })

	p := New(Options{
		Manager:       mgr,
		ModeStateFile: stateFile,
		ModelDefaultParams: map[string]map[string]any{
			"qwen-model":    {"temperature": 0.7, "top_p": 0.8},
			"glimmer-model": {"temperature": 1.0, "reasoning_effort": "low"},
		},
		Modes: []ModeDef{{
			Name:     "a4500",
			Alias:    "local-a4500",
			Default:  "qwen",
			KeepWarm: true,
			Options:  map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	})
	mgr.SetIdleExempt(p.IsModelIdleExempt)
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	// 1. Direct request to inactive mode option is rejected with 409 Conflict (no thrash).
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"glimmer-model","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("direct inactive model status = %d, want 409", resp.StatusCode)
	}

	// 2. Active request wakes qwen, runs warmup once, and stays warm across SweepIdle.
	resp, err = http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"local-a4500","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("active mode chat status = %d, want 200", resp.StatusCode)
	}
	if warmups.Load() != 1 {
		t.Fatalf("warmups = %d, want 1", warmups.Load())
	}
	// SweepIdle well past IdleTTL must keep active keep_warm model loaded.
	mgr.SweepIdle(context.Background(), time.Now().Add(10*time.Minute))
	if snap, _ := mgr.ModelSnapshot("qwen-model"); snap.State != driver.StateActive {
		t.Fatalf("keep_warm active model evicted by SweepIdle: %s", snap.State)
	}

	// 3. Switching gate returns fast 503 + Retry-After while switch is in flight.
	switchDone := make(chan int, 1)
	go func() {
		r, err := http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"glimmer"}`))
		if err != nil {
			switchDone <- 0
			return
		}
		r.Body.Close()
		switchDone <- r.StatusCode
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r, err := http.Get(srv.URL + "/api/v1/modes/a4500")
		if err == nil {
			var cur modeStatus
			_ = json.NewDecoder(r.Body).Decode(&cur)
			r.Body.Close()
			if cur.Switching {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	resp, err = http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"local-a4500","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("during switch status=%d retry-after=%q, want 503 with Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if code := <-switchDone; code != http.StatusOK {
		t.Fatalf("switch status = %d, want 200", code)
	}

	// 4. Verify ModeStateFile persisted "glimmer" across a fresh Proxy instance.
	p2 := New(Options{
		Manager:       mgr,
		ModeStateFile: stateFile,
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen", KeepWarm: true,
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	})
	snap2, ok := p2.lookupMode("a4500")
	if !ok || snap2.activeOption != "glimmer" {
		t.Fatalf("restored mode from state file = %+v, want glimmer", snap2)
	}

	// 5. Turning mode off unloads glimmer and rejects requests with 503 Retry-After.
	resp, err = http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"off"}`))
	if err != nil {
		t.Fatal(err)
	}
	var offSt modeStatus
	_ = json.NewDecoder(resp.Body).Decode(&offSt)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || offSt.ActiveOption != "off" || offSt.ActiveModel != "" {
		t.Fatalf("off mode status=%d body=%+v", resp.StatusCode, offSt)
	}
	if snap, _ := mgr.ModelSnapshot("glimmer-model"); snap.State != driver.StateUnloaded {
		t.Fatalf("glimmer state after off = %s, want Unloaded", snap.State)
	}
	resp, err = http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"local-a4500","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("request while off status=%d retry-after=%q, want 503", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	// 6. Verify default_params injection does not overwrite caller-supplied fields.
	req, _ := http.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"local-a4500","temperature":0.2,"messages":[]}`))
	if err := RewriteJSONRequest(req, "glimmer-model", map[string]any{"temperature": 1.0, "reasoning_effort": "low"}); err != nil {
		t.Fatalf("RewriteJSONRequest: %v", err)
	}
	bodyBytes, _ := io.ReadAll(req.Body)
	var parsed map[string]any
	if err := json.Unmarshal(bodyBytes, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["model"] != "glimmer-model" || parsed["temperature"] != 0.2 || parsed["reasoning_effort"] != "low" {
		t.Fatalf("rewritten body = %+v", parsed)
	}
	_ = lastBody
}

func TestProxyModeSwitchingProgressAndETA(t *testing.T) {
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{WakeDelay: 150 * time.Millisecond})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{WakeDelay: 150 * time.Millisecond})
	mgr, _, srv := newProxyHarness(t, Options{
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second},
	)

	runSwitch := func(option string) chan int {
		done := make(chan int, 1)
		go func() {
			resp, err := http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"`+option+`"}`))
			if err != nil {
				done <- 0
				return
			}
			resp.Body.Close()
			done <- resp.StatusCode
		}()
		return done
	}
	waitSwitching := func() modeStatus {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := http.Get(srv.URL + "/api/v1/modes/a4500")
			if err == nil {
				var st modeStatus
				_ = json.NewDecoder(resp.Body).Decode(&st)
				resp.Body.Close()
				if st.Switching && st.SwitchingElapsedSeconds != nil {
					return st
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("mode never reported switching with progress")
		return modeStatus{}
	}
	chatDuringSwitch := func() (int, string, map[string]any) {
		resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"local-a4500","messages":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			Error struct {
				Message string         `json:"message"`
				Code    string         `json:"code"`
				Details map[string]any `json:"details"`
			} `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body.Error.Message, body.Error.Details
	}

	// First switch: glimmer has no benchmark yet, so progress has elapsed/phase
	// but no ETA.
	done := runSwitch("glimmer")
	st := waitSwitching()
	if st.SwitchingTo != "glimmer" || st.SwitchingTargetModel != "glimmer-model" || st.SwitchingPhase == "" {
		t.Fatalf("switching status = %+v", st)
	}
	if *st.SwitchingElapsedSeconds < 0 || st.SwitchingPhaseSeconds == nil {
		t.Fatalf("switching elapsed fields = %+v", st)
	}
	status, msg, details := chatDuringSwitch()
	if status != http.StatusServiceUnavailable {
		t.Fatalf("chat during switch status = %d, want 503", status)
	}
	if details["mode_switching"] != nil {
		t.Fatalf("unexpected details shape: %+v", details)
	}
	if details["mode"] != "a4500" || details["switching_to"] != "glimmer" || details["target_model"] != "glimmer-model" {
		t.Fatalf("progress details = %+v", details)
	}
	if _, ok := details["elapsed_seconds"]; !ok {
		t.Fatalf("details missing elapsed_seconds: %+v", details)
	}
	if _, ok := details["phase"]; !ok {
		t.Fatalf("details missing phase: %+v", details)
	}
	if _, ok := details["eta_seconds"]; ok {
		t.Fatalf("unexpected eta before any benchmark: %+v", details)
	}
	if !strings.Contains(msg, "phase=") || !strings.Contains(msg, "elapsed=") || !strings.Contains(msg, "glimmer-model") {
		t.Fatalf("switch message = %q", msg)
	}
	if code := <-done; code != http.StatusOK {
		t.Fatalf("first switch status = %d, want 200", code)
	}
	bmSnap, _ := mgr.ModelSnapshot("glimmer-model")
	if bmSnap.WakeBenchmark == nil || bmSnap.WakeBenchmark.Samples == 0 {
		t.Fatalf("glimmer wake benchmark not recorded: %+v", bmSnap.WakeBenchmark)
	}

	// Switch to qwen and back to glimmer so glimmer has a benchmark; the next
	// switch to glimmer must include an ETA derived from it.
	if code := <-runSwitch("qwen"); code != http.StatusOK {
		t.Fatalf("switch to qwen status = %d, want 200", code)
	}
	done = runSwitch("glimmer")
	waitSwitching()
	status, _, details = chatDuringSwitch()
	if status != http.StatusServiceUnavailable {
		t.Fatalf("chat during second switch status = %d, want 503", status)
	}
	eta, ok := details["eta_seconds"].(float64)
	if !ok || eta < 0 {
		t.Fatalf("details missing eta_seconds after benchmark: %+v", details)
	}
	bench, ok := details["benchmark"].(map[string]any)
	if !ok || bench["samples"] == nil || bench["average_seconds"] == nil {
		t.Fatalf("details missing benchmark: %+v", details)
	}
	if code := <-done; code != http.StatusOK {
		t.Fatalf("second switch to glimmer status = %d, want 200", code)
	}
}

func TestErrorDetailsModeInactiveAndOff(t *testing.T) {
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{})
	_, _, srv := newProxyHarness(t, Options{
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)

	// Direct request for an inactive option: 409 with mode details and the
	// existing mode_inactive_model code.
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"glimmer-model","messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("inactive option status = %d, want 409", resp.StatusCode)
	}
	env := decodeAPIError(t, resp)
	if env.Error.Type != "conflict" || env.Error.Code != "mode_inactive_model" {
		t.Fatalf("type/code = %q/%q", env.Error.Type, env.Error.Code)
	}
	wantMsg := `model "glimmer-model" is not the active option of mode "a4500" (active: "qwen")`
	if env.Error.Message != wantMsg {
		t.Fatalf("message = %q, want %q", env.Error.Message, wantMsg)
	}
	d := env.Error.Details
	if d["mode"] != "a4500" || d["requested_model"] != "glimmer-model" ||
		d["active_option"] != "qwen" || d["active_model"] != "qwen-model" {
		t.Fatalf("details = %#v", d)
	}

	// Turn the mode off, then request through the mode alias and via the
	// (inactive) model id; both get 503 mode_off with details.mode.
	resp, err = http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"off"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mode off status = %d, want 200", resp.StatusCode)
	}
	for _, model := range []string{"local-a4500", "glimmer-model"} {
		resp, err = http.Post(srv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"`+model+`","messages":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("%s while mode off status = %d, want 503", model, resp.StatusCode)
		}
		if ra := resp.Header.Get("Retry-After"); ra != "5" {
			t.Fatalf("%s while mode off Retry-After = %q, want 5", model, ra)
		}
		env = decodeAPIError(t, resp)
		if env.Error.Type != "service_unavailable" || env.Error.Code != "mode_off" {
			t.Fatalf("%s type/code = %q/%q", model, env.Error.Type, env.Error.Code)
		}
		if !strings.Contains(env.Error.Message, `mode "a4500"`) || !strings.Contains(env.Error.Message, "off") {
			t.Fatalf("%s message = %q", model, env.Error.Message)
		}
		if len(env.Error.Details) != 1 || env.Error.Details["mode"] != "a4500" {
			t.Fatalf("%s details = %#v", model, env.Error.Details)
		}
	}
}

func TestHideInactiveModeModelsFiltersModelsList(t *testing.T) {
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{})
	standalone := newMockDriver(t, "standalone-model", driver.MockOptions{})

	// Without the flag: all models and the mode alias are listed.
	_, _, srvDefault := newProxyHarness(t, Options{
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: standalone, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	resp, err := http.Get(srvDefault.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	var listDefault struct {
		Data []map[string]any `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listDefault)
	resp.Body.Close()
	idsDefault := make(map[string]bool)
	for _, obj := range listDefault.Data {
		idsDefault[obj["id"].(string)] = true
	}
	for _, want := range []string{"qwen-model", "glimmer-model", "standalone-model", "local-a4500"} {
		if !idsDefault[want] {
			t.Fatalf("default /v1/models missing %q: %v", want, idsDefault)
		}
	}

	// With the flag: inactive option model (glimmer-model) is hidden.
	// The active option (qwen-model), the standalone model, and the mode
	// alias (local-a4500) remain visible.
	_, _, srvHidden := newProxyHarness(t, Options{
		HideInactiveModeModels: true,
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: standalone, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	resp, err = http.Get(srvHidden.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	var listHidden struct {
		Data []map[string]any `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listHidden)
	resp.Body.Close()
	idsHidden := make(map[string]bool)
	for _, obj := range listHidden.Data {
		idsHidden[obj["id"].(string)] = true
	}
	if idsHidden["glimmer-model"] {
		t.Fatalf("hidden /v1/models still lists inactive option glimmer-model: %v", idsHidden)
	}
	for _, want := range []string{"qwen-model", "standalone-model", "local-a4500"} {
		if !idsHidden[want] {
			t.Fatalf("hidden /v1/models missing %q: %v", want, idsHidden)
		}
	}
}

func TestHideInactiveModeModelsModeObjectFiltering(t *testing.T) {
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{})
	_, _, srv := newProxyHarness(t, Options{
		HideInactiveModeModels: true,
		ModelAliases:           map[string]string{"qwen-alias": "qwen-model", "glimmer-alias": "glimmer-model"},
		Modes: []ModeDef{{
			Name: "a4500", Alias: "local-a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)

	listIDs := func() map[string]bool {
		resp, err := http.Get(srv.URL + "/v1/models")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var list struct {
			Data []map[string]any `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
			t.Fatal(err)
		}
		ids := make(map[string]bool)
		for _, obj := range list.Data {
			ids[obj["id"].(string)] = true
		}
		return ids
	}
	getModeObj := func() map[string]any {
		resp, err := http.Get(srv.URL + "/v1/models/local-a4500")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var obj map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&obj); err != nil {
			t.Fatal(err)
		}
		return obj
	}

	// Aliases of hidden models are hidden; aliases of visible models stay (T24).
	ids := listIDs()
	if ids["glimmer-alias"] || ids["glimmer-model"] {
		t.Fatalf("inactive option and its alias must be hidden: %v", ids)
	}
	for _, want := range []string{"qwen-model", "qwen-alias", "local-a4500"} {
		if !ids[want] {
			t.Fatalf("missing %q: %v", want, ids)
		}
	}

	// Public mode object exposes only the active option and its model state (T24).
	obj := getModeObj()
	opts, ok := obj["options"].(map[string]any)
	if !ok || len(opts) != 1 || opts["qwen"] != "qwen-model" {
		t.Fatalf("options = %+v, want only the active option", obj["options"])
	}
	states, ok := obj["model_states"].(map[string]any)
	if !ok || len(states) != 1 {
		t.Fatalf("model_states = %+v, want only the active model", obj["model_states"])
	}
	if _, hasGlimmer := states["glimmer-model"]; hasGlimmer {
		t.Fatalf("model_states contains inactive model: %+v", states)
	}

	// Off mode: empty options/model_states and all option models hidden (T24).
	resp, err := http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"off"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mode off status = %d, want 200", resp.StatusCode)
	}
	obj = getModeObj()
	opts, ok = obj["options"].(map[string]any)
	if !ok || len(opts) != 0 {
		t.Fatalf("off mode options = %+v, want empty", obj["options"])
	}
	states, ok = obj["model_states"].(map[string]any)
	if !ok || len(states) != 0 {
		t.Fatalf("off mode model_states = %+v, want empty", obj["model_states"])
	}
	ids = listIDs()
	if ids["qwen-model"] || ids["glimmer-model"] || ids["qwen-alias"] || ids["glimmer-alias"] {
		t.Fatalf("off mode must hide all option models and aliases: %v", ids)
	}
	if !ids["local-a4500"] {
		t.Fatalf("stable mode alias must remain listed: %v", ids)
	}
}

func TestReloadModeReconcileAndStateFile(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "modes.json")
	if err := os.WriteFile(stateFile, []byte(`{"a4500":"glimmer","oldmode":"off"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	drivers := []*driver.MockDriver{
		newMockDriver(t, "qwen-model", driver.MockOptions{}),
		newMockDriver(t, "glimmer-model", driver.MockOptions{}),
		newMockDriver(t, "fresh-model", driver.MockOptions{}),
		newMockDriver(t, "one-model", driver.MockOptions{}),
		newMockDriver(t, "two-model", driver.MockOptions{}),
		newMockDriver(t, "old-model", driver.MockOptions{}),
	}
	modelOpts := make([]manager.ModelOptions, 0, len(drivers))
	for _, d := range drivers {
		modelOpts = append(modelOpts, manager.ModelOptions{Driver: d, IdleTTL: time.Minute, StartupTimeout: time.Second})
	}
	_, p, _ := newProxyHarness(t, Options{
		ModeStateFile: stateFile,
		Modes: []ModeDef{
			{
				Name: "a4500", Alias: "local-a4500", Default: "qwen",
				Options:  map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
				KeepWarm: true,
			},
			{
				Name: "oldmode", Alias: "old-alias", Default: "old",
				Options: map[string]string{"old": "old-model"},
			},
		},
	}, modelOpts...)

	snap, ok := p.lookupMode("a4500")
	if !ok || snap.activeOption != "glimmer" {
		t.Fatalf("initial a4500 = %+v, want active glimmer", snap)
	}
	if p.Switching("a4500") {
		t.Fatal("fresh mode should not be switching")
	}
	if got := p.ActiveOption("a4500"); got != "glimmer" {
		t.Fatalf("ActiveOption(a4500) = %q, want glimmer", got)
	}
	if got := p.ActiveOption("oldmode"); got != modeOptionOff {
		t.Fatalf("ActiveOption(oldmode) = %q, want off", got)
	}

	falseVal, trueVal := false, true
	newCfg := &config.Config{
		Models: []config.ModelConfig{
			{Name: "qwen-model", Engine: config.EngineMock},
			{Name: "glimmer-model", Engine: config.EngineMock},
			{Name: "fresh-model", Engine: config.EngineMock},
			{Name: "one-model", Engine: config.EngineMock},
			{Name: "two-model", Engine: config.EngineMock, Aliases: []string{"chat"}},
		},
		Modes: map[string]config.ModeConfig{
			"a4500": {
				Alias: "local-renamed", Default: "qwen",
				Options:  map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model", "fresh": "fresh-model"},
				KeepWarm: &falseVal,
				AutoWake: &trueVal,
			},
			"newmode": {
				Default:  "two",
				Options:  map[string]string{"one": "one-model", "two": "two-model"},
				AutoWake: &trueVal,
			},
		},
	}
	if err := p.ApplyConfig(newCfg, &config.Plan{}); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}

	snap, ok = p.lookupMode("a4500")
	if !ok {
		t.Fatal("a4500 missing after reload")
	}
	if snap.activeOption != "glimmer" {
		t.Fatalf("active option = %q, want preserved glimmer", snap.activeOption)
	}
	if snap.alias != "local-renamed" || snap.defaultOption != "qwen" || snap.keepWarm || !snap.autoWake {
		t.Fatalf("a4500 updated fields = %+v", snap)
	}
	if _, has := snap.options["fresh"]; !has || len(snap.options) != 3 {
		t.Fatalf("a4500 options = %+v, want fresh added", snap.options)
	}
	if _, ok := p.lookupMode("local-a4500"); ok {
		t.Fatal("removed alias local-a4500 still resolves")
	}
	if _, ok := p.lookupMode("local-renamed"); !ok {
		t.Fatal("new alias local-renamed does not resolve")
	}

	newMode, ok := p.lookupMode("newmode")
	if !ok {
		t.Fatal("newmode missing after reload")
	}
	if newMode.activeOption != "two" || newMode.alias != "newmode" || newMode.defaultOption != "two" || !newMode.autoWake {
		t.Fatalf("newmode = %+v", newMode)
	}
	if _, ok := p.lookupMode("oldmode"); ok {
		t.Fatal("removed mode oldmode still resolves")
	}
	if _, ok := p.lookupMode("old-alias"); ok {
		t.Fatal("removed mode alias old-alias still resolves")
	}

	p.modeMu.RLock()
	if _, exists := p.modelToMode["old-model"]; exists {
		t.Errorf("removed mode model still in modelToMode: %v", p.modelToMode)
	}
	if p.modelToMode["fresh-model"] != "a4500" || p.modelToMode["two-model"] != "newmode" {
		t.Errorf("modelToMode not rebuilt: %v", p.modelToMode)
	}
	p.modeMu.RUnlock()

	if cm := p.loadConfigMaps(); cm.modelAliases["chat"] != "two-model" {
		t.Fatalf("config maps alias chat = %q, want two-model", cm.modelAliases["chat"])
	}

	// No auto-wake on reload: newly added mode's model stays Unloaded.
	if ms, ok := p.manager.ModelSnapshot("two-model"); !ok || ms.State != driver.StateUnloaded {
		t.Fatalf("new mode model state = %+v, want Unloaded (no auto-wake on reload)", ms)
	}

	data, err := os.ReadFile(stateFile)
	if err != nil {
		t.Fatal(err)
	}
	var saved map[string]string
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatalf("decode state file: %v", err)
	}
	if len(saved) != 2 || saved["a4500"] != "glimmer" || saved["newmode"] != "two" {
		t.Fatalf("state file = %v, want full new map with surviving+new defaults", saved)
	}
	if _, exists := saved["oldmode"]; exists {
		t.Fatalf("removed mode still in state file: %v", saved)
	}
}

func TestReloadModeReconcileRejectsDefensiveSwitchingRace(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "modes.json")
	if err := os.WriteFile(stateFile, []byte(`{"a4500":"qwen"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	qwen := newMockDriver(t, "qwen-model", driver.MockOptions{})
	glimmer := newMockDriver(t, "glimmer-model", driver.MockOptions{})
	_, p, _ := newProxyHarness(t, Options{
		ModeStateFile: stateFile,
		Modes: []ModeDef{{
			Name: "a4500", Default: "qwen",
			Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
		}},
	},
		manager.ModelOptions{Driver: qwen, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: glimmer, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)

	p.modeMu.Lock()
	p.modes["a4500"].switching = true
	p.modes["a4500"].switchingTo = "glimmer"
	p.modeMu.Unlock()
	if !p.Switching("a4500") {
		t.Fatal("Switching(a4500) = false, want true")
	}

	before, err := os.ReadFile(stateFile)
	if err != nil {
		t.Fatal(err)
	}
	newCfg := &config.Config{
		Models: []config.ModelConfig{
			{Name: "qwen-model", Engine: config.EngineMock},
			{Name: "glimmer-model", Engine: config.EngineMock},
		},
		Modes: map[string]config.ModeConfig{
			"a4500": {
				Default: "glimmer",
				Options: map[string]string{"qwen": "qwen-model", "glimmer": "glimmer-model"},
			},
		},
	}
	if err := p.ApplyConfig(newCfg, &config.Plan{}); err == nil {
		t.Fatal("ApplyConfig succeeded while a mode was switching, want defensive error")
	}
	snap, ok := p.lookupMode("a4500")
	if !ok || snap.activeOption != "qwen" || snap.defaultOption != "qwen" {
		t.Fatalf("mode mutated on rejected reconcile: %+v", snap)
	}
	after, err := os.ReadFile(stateFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("state file rewritten on rejected reconcile: before=%q after=%q", before, after)
	}
}
