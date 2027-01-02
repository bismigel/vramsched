package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
)

type rejectRouteAdmitter map[string]bool

func (a rejectRouteAdmitter) AdmitModel(_ context.Context, modelID string, _, _ int64) error {
	if a[modelID] {
		return errors.New("test capacity blocker")
	}
	return nil
}

func routeTestOptions() Options {
	return Options{Routes: map[string]RouteConfig{
		"route:nitro":     {Target: "nitro", Fallback: "auto"},
		"route:reference": {Target: "reference", Fallback: "auto"},
		"route:auto":      {Candidates: []string{"nitro", "reference"}},
	}}
}

func postRouteChat(t *testing.T, srvURL, model string, stream bool) (int, []byte) {
	t.Helper()
	body := fmt.Sprintf("{\"model\":%q,\"messages\":[]}", model)
	if stream {
		body = fmt.Sprintf("{\"model\":%q,\"stream\":true,\"messages\":[]}", model)
	}
	resp, err := http.Post(srvURL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", model, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, data
}

func decodeRouteObject(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		t.Fatalf("decode response: %v; body = %s", err, data)
	}
	return obj
}

func TestRouteFallbackUsesNextAvailableCandidate(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	mgr, _, srv := newProxyHarness(t, routeTestOptions(),
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	mgr.SetAdmitter(rejectRouteAdmitter{"nitro": true})

	status, body := postRouteChat(t, srv.URL, "route:nitro", false)
	if status != http.StatusOK {
		t.Fatalf("status = %d body = %s", status, body)
	}
	obj := decodeRouteObject(t, body)
	if obj["model"] != "reference" {
		t.Fatalf("model = %v, want reference; body = %s", obj["model"], body)
	}
	if snap, _ := mgr.ModelSnapshot("nitro"); snap.State != driver.StateUnloaded {
		t.Fatalf("nitro state = %s, want Unloaded", snap.State)
	}
	if snap, _ := mgr.ModelSnapshot("reference"); snap.State != driver.StateActive {
		t.Fatalf("reference state = %s, want Active", snap.State)
	}
}

func TestRouteStrictDoesNotFallback(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	mgr, _, srv := newProxyHarness(t, Options{Routes: map[string]RouteConfig{
		"route:nitro": {Target: "nitro"},
	}},
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	mgr.SetAdmitter(rejectRouteAdmitter{"nitro": true})
	status, _ := postRouteChat(t, srv.URL, "route:nitro", false)
	if status == http.StatusOK {
		t.Fatal("strict route unexpectedly succeeded")
	}
	if snap, _ := mgr.ModelSnapshot("reference"); snap.State != driver.StateUnloaded {
		t.Fatalf("reference state = %s, want Unloaded", snap.State)
	}
}

func TestRouteFallbackExhaustionDoesNotLoop(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	mgr, _, srv := newProxyHarness(t, routeTestOptions(),
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	mgr.SetAdmitter(rejectRouteAdmitter{"nitro": true, "reference": true})
	status, body := postRouteChat(t, srv.URL, "route:nitro", false)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d body = %s", status, body)
	}
	obj := decodeRouteObject(t, body)
	errObj := obj["error"].(map[string]any)
	if errObj["code"] != "no_available_route" {
		t.Fatalf("code = %v body = %s", errObj["code"], body)
	}
	details := errObj["details"].(map[string]any)
	attempts := details["attempts"].([]any)
	if len(attempts) != 2 {
		t.Fatalf("attempts = %+v, want two", attempts)
	}
	first := attempts[0].(map[string]any)
	second := attempts[1].(map[string]any)
	if first["candidate"] != "nitro" || second["candidate"] != "reference" {
		t.Fatalf("attempts = %+v, want nitro then reference", attempts)
	}
}

func TestRouteAutoWakeOnDemandFalse(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	wake := false
	opts := routeTestOptions()
	opts.Routes["route:auto"] = RouteConfig{Candidates: []string{"nitro", "reference"}, WakeOnDemand: &wake}
	mgr, _, srv := newProxyHarness(t, opts,
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	status, body := postRouteChat(t, srv.URL, "route:auto", false)
	if status != http.StatusServiceUnavailable || !strings.Contains(string(body), "no_available_route") {
		t.Fatalf("status = %d body = %s", status, body)
	}
	if _, err := mgr.Acquire(context.Background(), "reference", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Release("reference"); err != nil {
		t.Fatal(err)
	}
	status, body = postRouteChat(t, srv.URL, "route:auto", false)
	if status != http.StatusOK || !strings.Contains(string(body), "reference") {
		t.Fatalf("status = %d body = %s", status, body)
	}
}

func TestRouteStreamingFallback(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	opts := routeTestOptions()
	opts.SSEKeepaliveInterval = 5 * time.Millisecond
	mgr, _, srv := newProxyHarness(t, opts,
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	mgr.SetAdmitter(rejectRouteAdmitter{"nitro": true})
	status, body := postRouteChat(t, srv.URL, "route:auto", true)
	if status != http.StatusOK {
		t.Fatalf("status = %d body = %s", status, body)
	}
	if !strings.Contains(string(body), "Hello") || !strings.Contains(string(body), "reference") {
		t.Fatalf("stream did not come from reference: %s", body)
	}
	if strings.Contains(string(body), "no_available_route") {
		t.Fatalf("unexpected exhaustion frame: %s", body)
	}
}

func TestRouteAutoPrefersActiveCandidate(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	mgr, _, srv := newProxyHarness(t, routeTestOptions(),
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	if _, err := mgr.Acquire(context.Background(), "reference", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Release("reference"); err != nil {
		t.Fatal(err)
	}
	status, body := postRouteChat(t, srv.URL, "route:auto", false)
	if status != http.StatusOK {
		t.Fatalf("status = %d body = %s", status, body)
	}
	obj := decodeRouteObject(t, body)
	if obj["model"] != "reference" {
		t.Fatalf("model = %v, want already-active reference; body = %s", obj["model"], body)
	}
	if snap, _ := mgr.ModelSnapshot("nitro"); snap.State != driver.StateUnloaded {
		t.Fatalf("nitro state = %s, want Unloaded", snap.State)
	}
}

func TestRouteFallbackDeduplicatesCanonicalAliases(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	opts := Options{
		ModelAliases: map[string]string{"nitro-alias": "nitro"},
		Routes: map[string]RouteConfig{
			"route:nitro": {Target: "nitro", Fallback: "auto"},
			"route:auto":  {Candidates: []string{"nitro-alias", "reference"}},
		},
	}
	mgr, _, srv := newProxyHarness(t, opts,
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	mgr.SetAdmitter(rejectRouteAdmitter{"nitro": true, "reference": true})
	status, body := postRouteChat(t, srv.URL, "route:nitro", false)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d body = %s", status, body)
	}
	obj := decodeRouteObject(t, body)
	attempts := obj["error"].(map[string]any)["details"].(map[string]any)["attempts"].([]any)
	if len(attempts) != 2 {
		t.Fatalf("attempts = %+v, want canonical alias to be skipped", attempts)
	}
}

func TestRouteApplyConfigReloadsRoutes(t *testing.T) {
	p := New(Options{Routes: map[string]RouteConfig{
		"route:auto": {Candidates: []string{"nitro"}},
	}})
	newCfg := &config.Config{Routes: map[string]config.RouteConfig{
		"route:auto":  {Candidates: []string{"reference"}},
		"route:nitro": {Target: "nitro", Fallback: "auto"},
	}}
	if err := p.ApplyConfig(newCfg, &config.Plan{}); err != nil {
		t.Fatal(err)
	}
	cm := p.loadConfigMaps()
	if got := cm.routes["route:auto"].Candidates[0]; got != "reference" {
		t.Fatalf("route:auto candidate = %q, want reference", got)
	}
	if _, ok := cm.routes["route:nitro"]; !ok {
		t.Fatal("route:nitro missing after reload")
	}
}

func TestRouteModelAdvertisement(t *testing.T) {
	nitro := newMockDriver(t, "nitro", driver.MockOptions{})
	reference := newMockDriver(t, "reference", driver.MockOptions{})
	_, _, srv := newProxyHarness(t, routeTestOptions(),
		manager.ModelOptions{Driver: nitro, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: reference, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	resp, err := http.Get(srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	var list map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&list)
	_ = resp.Body.Close()
	found := map[string]bool{}
	for _, item := range list["data"].([]any) {
		obj := item.(map[string]any)
		id, _ := obj["id"].(string)
		if strings.HasPrefix(id, "route:") {
			found[id] = obj["route"] == true
		}
	}
	for _, id := range []string{"route:auto", "route:nitro", "route:reference"} {
		if !found[id] {
			t.Errorf("missing route advertisement %s: %+v", id, list["data"])
		}
	}
	resp, err = http.Get(srv.URL + "/v1/models/route:nitro")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var obj map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&obj)
	if obj["target"] != "nitro" || obj["fallback"] != "auto" {
		t.Fatalf("route object = %+v", obj)
	}
}
