package proxy_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/app"
	"github.com/bismigel/vramsched/internal/config"
)

func reloadTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func buildReloadEndpointApp(t *testing.T, yamlText string) (*app.App, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(yamlText), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	application, err := app.Build(context.Background(), cfg, reloadTestLogger(), nil)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = application.Close(ctx)
	})
	return application, path
}

func postReload(handler http.Handler, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/reload", strings.NewReader("ignored body"))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeReloadError(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body struct {
		Error struct {
			Message string         `json:"message"`
			Type    string         `json:"type"`
			Code    string         `json:"code"`
			Param   any            `json:"param"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	if body.Error.Type != "invalid_request_error" {
		t.Fatalf("error.type = %q, want invalid_request_error", body.Error.Type)
	}
	return map[string]any{
		"message": body.Error.Message,
		"type":    body.Error.Type,
		"code":    body.Error.Code,
		"details": body.Error.Details,
	}
}

func TestReloadEndpointAuthAndSummaryShape(t *testing.T) {
	yamlText := `server:
  listen_addr: ":8080"
  auth:
    admin_token_env: RELOAD_TEST_ADMIN_TOKEN
models:
  - name: alpha
    engine: mock
  - name: gamma
    engine: mock
`
	t.Setenv("RELOAD_TEST_ADMIN_TOKEN", "fictional-admin-token")
	application, path := buildReloadEndpointApp(t, yamlText)
	application.SetReloadSource(path, false)

	// Admin scoped: missing or wrong bearer token is rejected.
	for _, token := range []string{"", "wrong-token"} {
		rec := postReload(application.Handler, token)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("reload token %q status = %d, want 401", token, rec.Code)
		}
	}

	if err := os.WriteFile(path, []byte(`server:
  listen_addr: ":8080"
  auth:
    admin_token_env: RELOAD_TEST_ADMIN_TOKEN
models:
  - name: alpha
    engine: mock
  - name: beta
    engine: mock
`), 0o600); err != nil {
		t.Fatal(err)
	}
	rec := postReload(application.Handler, "fictional-admin-token")
	if rec.Code != http.StatusOK {
		t.Fatalf("reload status = %d body=%s", rec.Code, rec.Body.String())
	}
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode success body: %v", err)
	}
	if raw["reloaded"] != true {
		t.Fatalf("reloaded = %#v, want true", raw["reloaded"])
	}
	for _, key := range []string{"added", "removed", "updated"} {
		arr, ok := raw[key].([]any)
		if !ok {
			t.Fatalf("%s = %#v, want JSON array always present", key, raw[key])
		}
		switch key {
		case "added":
			if len(arr) != 1 || arr[0] != "beta" {
				t.Fatalf("added = %#v, want [beta]", arr)
			}
		case "removed":
			if len(arr) != 1 || arr[0] != "gamma" {
				t.Fatalf("removed = %#v, want [gamma]", arr)
			}
		case "updated":
			if len(arr) != 0 {
				t.Fatalf("updated = %#v, want []", arr)
			}
		}
	}
	if raw["unchanged"] != float64(1) {
		t.Fatalf("unchanged = %#v, want 1", raw["unchanged"])
	}
}

func TestReloadEndpointTypedErrors(t *testing.T) {
	base := `server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
`
	t.Run("unavailable", func(t *testing.T) {
		application, _ := buildReloadEndpointApp(t, base)
		rec := postReload(application.Handler, "")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		if e["code"] != "reload_unavailable" || e["message"] != "config reload rejected" {
			t.Fatalf("error = %#v", e)
		}
	})

	t.Run("demo_config", func(t *testing.T) {
		application, path := buildReloadEndpointApp(t, base)
		application.SetReloadSource(path, true)
		rec := postReload(application.Handler, "")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		if e["code"] != "demo_config" || e["message"] != "config reload rejected" {
			t.Fatalf("error = %#v", e)
		}
	})

	t.Run("reload_invalid_config", func(t *testing.T) {
		application, path := buildReloadEndpointApp(t, base)
		application.SetReloadSource(path, false)
		if err := os.WriteFile(path, []byte("models:\n  - name: bad\n    engine: mock\n    unknown_field: 1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		rec := postReload(application.Handler, "")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		msg, _ := e["message"].(string)
		if e["code"] != "reload_invalid_config" || !strings.Contains(msg, "unknown_field") {
			t.Fatalf("error = %#v, want parse error in message", e)
		}
	})

	t.Run("reload_conflict_details_shape", func(t *testing.T) {
		initial := `server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
    vram_mb: 1024
`
		application, path := buildReloadEndpointApp(t, initial)
		// Wake alpha so the hard vram_mb change conflicts while Active.
		wakeReq := httptest.NewRequest(http.MethodPost, "/api/v1/models/alpha/wake", nil)
		wakeRec := httptest.NewRecorder()
		application.Handler.ServeHTTP(wakeRec, wakeReq)
		if wakeRec.Code != http.StatusOK {
			t.Fatalf("wake status = %d body=%s", wakeRec.Code, wakeRec.Body.String())
		}
		application.SetReloadSource(path, false)
		if err := os.WriteFile(path, []byte(`server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
    vram_mb: 2048
`), 0o600); err != nil {
			t.Fatal(err)
		}
		rec := postReload(application.Handler, "")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		if e["code"] != "reload_conflict" || e["message"] != "config reload rejected" {
			t.Fatalf("error = %#v", e)
		}
		details, _ := e["details"].(map[string]any)
		conflicts, _ := details["conflicts"].([]any)
		if len(conflicts) == 0 {
			t.Fatalf("details.conflicts = %#v", details)
		}
		var found map[string]any
		for _, raw := range conflicts {
			c, _ := raw.(map[string]any)
			if c["field"] == "vram_mb" {
				found = c
			}
		}
		if found == nil || found["subject"] != "alpha" || found["reason"] != "hard change requires Unloaded" || found["state"] != "Active" {
			t.Fatalf("conflict = %#v (all=%#v)", found, conflicts)
		}
	})

	t.Run("reload_conflict_immutable_omits_empty_fields", func(t *testing.T) {
		application, path := buildReloadEndpointApp(t, base)
		application.SetReloadSource(path, false)
		if err := os.WriteFile(path, []byte(`server:
  listen_addr: ":9090"
models:
  - name: alpha
    engine: mock
`), 0o600); err != nil {
			t.Fatal(err)
		}
		rec := postReload(application.Handler, "")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		details, _ := e["details"].(map[string]any)
		conflicts, _ := details["conflicts"].([]any)
		if len(conflicts) != 1 {
			t.Fatalf("details.conflicts = %#v", details)
		}
		c, _ := conflicts[0].(map[string]any)
		if c["subject"] != "server" || c["reason"] != "requires restart" {
			t.Fatalf("conflict = %#v", c)
		}
		if _, present := c["field"]; present {
			t.Fatalf("empty field was not omitted: %#v", c)
		}
		if _, present := c["state"]; present {
			t.Fatalf("empty state was not omitted: %#v", c)
		}
	})

	t.Run("reload_driver_error", func(t *testing.T) {
		application, path := buildReloadEndpointApp(t, base)
		application.SetReloadSource(path, false)
		if err := os.WriteFile(path, []byte(`server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
  - name: bad
    engine: k8s_pod
    k8s_pod:
      image: example.invalid/test:latest
      kubeconfig: /nonexistent/t23-kubeconfig
`), 0o600); err != nil {
			t.Fatal(err)
		}
		rec := postReload(application.Handler, "")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		msg, _ := e["message"].(string)
		if e["code"] != "reload_driver_error" || !strings.Contains(msg, "bad") {
			t.Fatalf("error = %#v, want reload_driver_error naming model", e)
		}
	})

	t.Run("reload_in_progress", func(t *testing.T) {
		application, path := buildReloadEndpointApp(t, base)
		application.SetReloadSource(path, false)
		entered := make(chan struct{})
		release := make(chan struct{})
		application.SetReloadHook(func(*config.Config, *config.Plan) error {
			close(entered)
			<-release
			return nil
		})
		var wg sync.WaitGroup
		wg.Add(1)
		firstErr := make(chan error, 1)
		go func() {
			defer wg.Done()
			_, err := application.Reload(context.Background())
			firstErr <- err
		}()
		<-entered
		rec := postReload(application.Handler, "")
		close(release)
		wg.Wait()
		if err := <-firstErr; err != nil {
			t.Fatalf("first Reload: %v", err)
		}
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		e := decodeReloadError(t, rec)
		if e["code"] != "reload_in_progress" || e["message"] != "config reload rejected" {
			t.Fatalf("error = %#v", e)
		}
	})
}

func TestReloadEndpointMidSwitchConflict(t *testing.T) {
	yamlText := `server:
  listen_addr: ":8080"
models:
  - name: qwen
    engine: mock
    mock:
      wake_delay: 400ms
  - name: glimmer
    engine: mock
    mock:
      wake_delay: 400ms
modes:
  a4500:
    default: qwen
    options:
      qwen: qwen
      glimmer: glimmer
`
	application, path := buildReloadEndpointApp(t, yamlText)
	application.SetReloadSource(path, false)
	srv := httptest.NewServer(application.Handler)
	defer srv.Close()

	switchDone := make(chan int, 1)
	go func() {
		resp, err := http.Post(srv.URL+"/api/v1/modes/a4500", "application/json", strings.NewReader(`{"option":"glimmer"}`))
		if err != nil {
			switchDone <- 0
			return
		}
		resp.Body.Close()
		switchDone <- resp.StatusCode
	}()

	deadline := time.Now().Add(3 * time.Second)
	switching := false
	for time.Now().Before(deadline) {
		resp, err := http.Get(srv.URL + "/api/v1/modes/a4500")
		if err == nil {
			var st struct {
				Switching bool `json:"switching"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			if st.Switching {
				switching = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !switching {
		t.Fatal("mode never entered switching state")
	}

	rec := postReload(application.Handler, "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("mid-switch reload status = %d body=%s", rec.Code, rec.Body.String())
	}
	e := decodeReloadError(t, rec)
	if e["code"] != "reload_conflict" {
		t.Fatalf("error = %#v", e)
	}
	details, _ := e["details"].(map[string]any)
	conflicts, _ := details["conflicts"].([]any)
	if len(conflicts) == 0 {
		t.Fatalf("details.conflicts = %#v", details)
	}
	found := false
	for _, raw := range conflicts {
		c, _ := raw.(map[string]any)
		if c["subject"] == "a4500" && c["field"] == "switching" {
			found = true
		}
	}
	if !found {
		t.Fatalf("conflicts = %#v, want a4500/switching", conflicts)
	}
	if code := <-switchDone; code != http.StatusOK {
		t.Fatalf("mode switch status = %d, want 200", code)
	}
}
