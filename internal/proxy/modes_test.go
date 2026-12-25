package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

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
