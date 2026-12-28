package proxy

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/manager"
)

func newUIProxyServer(t *testing.T, opts Options) *httptest.Server {
	t.Helper()
	mgr, err := manager.NewManager(manager.ManagerOptions{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mgr.Close(ctx)
	})
	if opts.Manager == nil {
		opts.Manager = mgr
	}
	if opts.Leases == nil {
		opts.Leases = lease.NewManager(nil, 5*time.Minute, time.Hour)
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	p := New(opts)
	srv := httptest.NewServer(p.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func TestUIServesEmbeddedHTML(t *testing.T) {
	srv := newUIProxyServer(t, Options{})
	for _, path := range []string{"/ui", "/ui/"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "text/html; charset=utf-8" {
			t.Fatalf("GET %s content-type = %q", path, ct)
		}
		html := string(body)
		if !strings.Contains(html, `id="vramsched-ui"`) {
			t.Fatalf("GET %s missing marker id", path)
		}
		if strings.Contains(html, "localStorage") {
			t.Fatalf("GET %s must not reference localStorage", path)
		}
		if !strings.Contains(html, "sessionStorage") {
			t.Fatalf("GET %s expected sessionStorage token handling", path)
		}
	}
}

func TestUIHTMLContainsNoDaemonDataOrToken(t *testing.T) {
	const token = "ui-sentinel-admin-token-value"
	srv := newUIProxyServer(t, Options{
		Auth: AuthOptions{AdminToken: token},
	})
	resp, err := http.Get(srv.URL + "/ui")
	if err != nil {
		t.Fatalf("GET /ui: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /ui without auth status = %d, want 200 (public static asset)", resp.StatusCode)
	}
	html := string(body)
	if strings.Contains(html, token) {
		t.Fatal("embedded /ui HTML must not contain the admin token")
	}
	if strings.Contains(html, "ui-sentinel-model") {
		t.Fatal("embedded /ui HTML must not contain daemon data")
	}
}

func TestUIDataRoutesKeepAdminScope(t *testing.T) {
	const token = "ui-admin-secret-token"
	srv := newUIProxyServer(t, Options{
		Auth: AuthOptions{AdminToken: token},
	})
	paths := []string{"/status", "/debug/telemetry", "/api/v1/modes", "/v1/leases"}
	for _, path := range paths {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s no auth: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET %s without token status = %d, want 401", path, resp.StatusCode)
		}

		req, err := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatalf("new request %s: %v", path, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err = http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s with auth: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized {
			t.Fatalf("GET %s with valid admin token still 401", path)
		}
	}
}

func TestUIStatusDemoFlag(t *testing.T) {
	for _, tc := range []struct {
		name string
		demo bool
	}{
		{"enabled", true},
		{"disabled", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newUIProxyServer(t, Options{Demo: tc.demo})
			resp, err := http.Get(srv.URL + "/status")
			if err != nil {
				t.Fatalf("GET /status: %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET /status status = %d, want 200", resp.StatusCode)
			}
			var payload map[string]any
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Fatalf("decode /status: %v", err)
			}
			v, present := payload["demo"]
			if tc.demo {
				if !present || v != true {
					t.Fatalf("/status demo = %v (present=%v), want true", v, present)
				}
			} else if present {
				t.Fatalf("/status unexpectedly contains demo field: %v", v)
			}
		})
	}
}
