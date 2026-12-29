package doctor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func writeTestConfig(t *testing.T, meminfo string, endpoint string, extra string) string {
	t.Helper()
	dir := t.TempDir()
	memPath := filepath.Join(dir, "meminfo")
	if err := os.WriteFile(memPath, []byte(meminfo), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := `server:
  listen_addr: "127.0.0.1:0"
observability:
  service_name: vramsched
telemetry:
  gpu: none
  meminfo_path: ` + memPath + `
models:
  - name: pinned-model
    engine: pinned
    pinned: true
    endpoint: ` + endpoint + `
    vram_mb: 1024
` + extra
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDoctorHealthy(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()
	path := writeTestConfig(t, "MemTotal: 8000000 kB\nMemAvailable: 5000000 kB\n", backend.URL, "")
	report := Run(context.Background(), path)
	if report.Failed() {
		t.Errorf("healthy report failed: %+v", report.Checks)
	}
	if len(report.Checks) < 5 {
		t.Fatalf("expected several checks, got %+v", report.Checks)
	}
	var sawMem, sawModel bool
	for _, c := range report.Checks {
		if c.Hint != "" {
			t.Errorf("healthy check has hint: %+v", c)
		}
		if c.Name == "memavailable" && c.Status == StatusOK && strings.Contains(c.Detail, "4882 MB") {
			sawMem = true
		}
		if c.Name == "model/pinned-model" && c.Status == StatusOK {
			sawModel = true
		}
	}
	if !sawMem {
		t.Errorf("memavailable check missing expected value: %+v", report.Checks)
	}
	if !sawModel {
		t.Errorf("model health check missing: %+v", report.Checks)
	}

	var out strings.Builder
	report.Print(&out)
	if !strings.Contains(out.String(), "[OK] config") {
		t.Errorf("Print output = %q", out.String())
	}
}

func TestDoctorReportsBrokenEndpointAndPort(t *testing.T) {
	// Simulate an occupied port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()

	dir := t.TempDir()
	memPath := filepath.Join(dir, "meminfo")
	_ = os.WriteFile(memPath, []byte("MemTotal: 1000 kB\nMemAvailable: 500 kB\n"), 0o644)
	cfg := `server:
  listen_addr: "` + addr + `"
telemetry:
  gpu: none
  meminfo_path: ` + memPath + `
models:
  - name: dead-vllm
    engine: vllm_sleep
    endpoint: http://127.0.0.1:1
    vram_mb: 1024
`
	path := filepath.Join(dir, "broken.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	report := Run(context.Background(), path)
	if !report.Failed() {
		t.Fatalf("expected failed report: %+v", report.Checks)
	}
	var sawPort, sawModel bool
	wantPortHint := fmt.Sprintf("Run ss -ltnp 'sport = :%d' to see what is listening; choose a different server.listen_addr if needed.", ln.Addr().(*net.TCPAddr).Port)
	for _, c := range report.Checks {
		if c.Name == "listen_port" && c.Status == StatusFail {
			sawPort = true
			if c.Hint != wantPortHint {
				t.Errorf("listen_port hint = %q, want %q", c.Hint, wantPortHint)
			}
		}
		if c.Name != "listen_port" && c.Hint != "" {
			t.Errorf("unexpected hint on %s: %+v", c.Name, c)
		}
		if c.Name == "model/dead-vllm" && c.Status == StatusFail {
			sawModel = true
		}
	}
	if !sawPort || !sawModel {
		t.Fatalf("expected port and model failures, got %+v", report.Checks)
	}
}

func TestListenHint(t *testing.T) {
	tests := []struct {
		name string
		addr string
		err  error
		want string
	}{
		{
			name: "wrapped address in use canonicalizes numeric port",
			addr: "127.0.0.1:08080",
			err:  fmt.Errorf("bind: %w", syscall.EADDRINUSE),
			want: "Run ss -ltnp 'sport = :8080' to see what is listening; choose a different server.listen_addr if needed.",
		},
		{
			name: "wrapped permission",
			addr: "127.0.0.1:8080",
			err:  fmt.Errorf("bind: %w", fs.ErrPermission),
			want: "Choose an unprivileged listen port such as 8080 or check the service account's bind permissions.",
		},
		{name: "other error", addr: "127.0.0.1:8080", err: errors.New("bind failed")},
		{name: "unmatched scope", addr: "127.0.0.1:8080", err: fmt.Errorf("bind: %w", syscall.EADDRNOTAVAIL)},
		{name: "nil error", addr: "127.0.0.1:8080"},
		{name: "invalid address", addr: "not-an-address", err: fmt.Errorf("bind: %w", syscall.EADDRINUSE)},
		{name: "service name", addr: "127.0.0.1:http", err: fmt.Errorf("bind: %w", syscall.EADDRINUSE)},
		{name: "port zero", addr: "127.0.0.1:0", err: fmt.Errorf("bind: %w", syscall.EADDRINUSE)},
		{name: "port too large", addr: "127.0.0.1:65536", err: fmt.Errorf("bind: %w", syscall.EADDRINUSE)},
		{name: "unsafe address", addr: "127.0.0.1:8080;touch /tmp/pwned", err: fmt.Errorf("bind: %w", syscall.EADDRINUSE)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := listenHint(tt.addr, tt.err); got != tt.want {
				t.Fatalf("listenHint(%q, %v) = %q, want %q", tt.addr, tt.err, got, tt.want)
			}
		})
	}
}

func TestGPUHint(t *testing.T) {
	tests := []struct {
		mode string
		want string
	}{
		{mode: "nvidia", want: "Run nvidia-smi -L as the vramsched service user; check GPU device access in the service or container."},
		{mode: "amd", want: "Run ls -l /dev/kfd /dev/dri as the vramsched service user; check device access and group membership."},
		{mode: "auto", want: "Try nvidia-smi -L (NVIDIA) or ls -l /dev/kfd /dev/dri (AMD) as the vramsched service user."},
		{mode: "none"},
		{mode: ""},
		{mode: "unknown"},
	}
	for _, tt := range tests {
		if got := gpuHint(tt.mode); got != tt.want {
			t.Errorf("gpuHint(%q) = %q, want %q", tt.mode, got, tt.want)
		}
	}
}

func TestReportHintFormatting(t *testing.T) {
	report := Report{Checks: []Check{
		{Name: "listen_port", Status: StatusFail, Detail: "cannot bind", Hint: "Run ss"},
		{Name: "gpu", Status: StatusOK, Detail: "detected"},
	}}
	var out strings.Builder
	report.Print(&out)
	wantPrint := "[FAIL] listen_port: cannot bind\n  Next: Run ss\n[OK] gpu: detected\n"
	if out.String() != wantPrint {
		t.Fatalf("Print output = %q, want %q", out.String(), wantPrint)
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	wantJSON := `{"checks":[{"name":"listen_port","status":"FAIL","detail":"cannot bind","hint":"Run ss"},{"name":"gpu","status":"OK","detail":"detected"}]}`
	if string(encoded) != wantJSON {
		t.Fatalf("JSON = %s, want %s", encoded, wantJSON)
	}
}

func TestDoctorGPUHints(t *testing.T) {
	const nvidiaHint = "Run nvidia-smi -L as the vramsched service user; check GPU device access in the service or container."
	const amdHint = "Run ls -l /dev/kfd /dev/dri as the vramsched service user; check device access and group membership."
	const autoHint = "Try nvidia-smi -L (NVIDIA) or ls -l /dev/kfd /dev/dri (AMD) as the vramsched service user."
	tests := []struct {
		name       string
		mode       string
		require    bool
		wantStatus Status
		wantHint   string
	}{
		{name: "nvidia collector error", mode: "nvidia", require: true, wantStatus: StatusFail, wantHint: nvidiaHint},
		{name: "amd collector error", mode: "amd", require: true, wantStatus: StatusFail, wantHint: amdHint},
		{name: "auto missing snapshot", mode: "auto", require: true, wantStatus: StatusFail, wantHint: autoHint},
		{name: "auto optional missing snapshot", mode: "auto", require: false, wantStatus: StatusWarn, wantHint: autoHint},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("PATH", dir)
			memPath := filepath.Join(dir, "meminfo")
			if err := os.WriteFile(memPath, []byte("MemTotal: 1000 kB\nMemAvailable: 500 kB\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			cfg := fmt.Sprintf(`server:
  listen_addr: "127.0.0.1:0"
telemetry:
  gpu: %s
  require_telemetry: %t
  nvidia_smi_path: %s
  amd_gpu_sysfs_root: %s
  meminfo_path: %s
models:
  - name: m
    engine: mock
`, tt.mode, tt.require, filepath.Join(dir, "missing-nvidia-smi"), filepath.Join(dir, "missing-sysfs"), memPath)
			path := filepath.Join(dir, "config.yaml")
			if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
				t.Fatal(err)
			}
			report := Run(context.Background(), path)
			var found bool
			for _, c := range report.Checks {
				if c.Name != "gpu" {
					continue
				}
				found = true
				if c.Status != tt.wantStatus || c.Hint != tt.wantHint {
					t.Fatalf("gpu check = %+v, want status %s and hint %q", c, tt.wantStatus, tt.wantHint)
				}
			}
			if !found {
				t.Fatalf("gpu check missing: %+v", report.Checks)
			}
		})
	}
}

func TestDoctorAutoCollectorErrorOmitsHint(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	cfg := fmt.Sprintf(`server:
  listen_addr: "127.0.0.1:0"
telemetry:
  gpu: auto
  require_telemetry: true
  nvidia_smi_path: %s
  amd_gpu_sysfs_root: %s
  meminfo_path: %s
models:
  - name: m
    engine: mock
`, filepath.Join(dir, "missing-nvidia-smi"), filepath.Join(dir, "missing-sysfs"), filepath.Join(dir, "missing-meminfo"))
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	report := Run(context.Background(), path)
	for _, c := range report.Checks {
		if c.Name == "gpu" {
			if c.Status != StatusFail || c.Hint != "" {
				t.Fatalf("gpu check = %+v, want FAIL without hint", c)
			}
			return
		}
	}
	t.Fatalf("gpu check missing: %+v", report.Checks)
}

func TestDoctorInvalidConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.yaml")
	_ = os.WriteFile(path, []byte("server:\n  listen_addr: ''\nmodels: []\n"), 0o644)
	report := Run(context.Background(), path)
	if !report.Failed() || len(report.Checks) != 1 || report.Checks[0].Name != "config" {
		t.Fatalf("report = %+v", report)
	}
}

func TestDoctorVLLMSleepChecksIsSleeping(t *testing.T) {
	sleepEnabled := false
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.WriteHeader(http.StatusOK)
		case "/is_sleeping":
			if !sleepEnabled {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"is_sleeping": false}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	extra := `  - name: vllm-model
    engine: vllm_sleep
    endpoint: ` + backend.URL + `
    vram_mb: 1024
`
	path := writeTestConfig(t, "MemTotal: 8000000 kB\nMemAvailable: 5000000 kB\n", backend.URL, extra)
	report := Run(context.Background(), path)
	var found bool
	for _, c := range report.Checks {
		if c.Name == "model/vllm-model" {
			found = true
			if c.Status != StatusFail || !strings.Contains(c.Detail, "sleep mode not enabled") {
				t.Fatalf("vllm check detail = %+v, want FAIL sleep mode", c)
			}
		}
	}
	if !found {
		t.Fatalf("missing vllm-model check: %+v", report.Checks)
	}

	sleepEnabled = true
	report = Run(context.Background(), path)
	found = false
	for _, c := range report.Checks {
		if c.Name == "model/vllm-model" {
			found = true
			if c.Status != StatusOK {
				t.Fatalf("vllm check detail = %+v, want OK", c)
			}
		}
	}
	if !found {
		t.Fatalf("missing vllm-model check on second run")
	}
}

func TestDoctorPerGPUDetail(t *testing.T) {
	dir := t.TempDir()
	memPath := filepath.Join(dir, "meminfo")
	_ = os.WriteFile(memPath, []byte("MemTotal: 8000000 kB\nMemAvailable: 5000000 kB\n"), 0o644)
	smi := filepath.Join(dir, "nvidia-smi")
	script := "#!/bin/sh\necho '0, GPU-a, NVIDIA RTX A4500, 20470, 3079, 17391'\necho '1, GPU-b, NVIDIA GeForce GTX 1660 SUPER, 6144, 383, 5761'\n"
	if err := os.WriteFile(smi, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := `server:
  listen_addr: "127.0.0.1:0"
telemetry:
  gpu: nvidia
  nvidia_smi_path: ` + smi + `
  meminfo_path: ` + memPath + `
models:
  - name: m
    engine: mock
`
	path := filepath.Join(dir, "config.yaml")
	_ = os.WriteFile(path, []byte(cfg), 0o644)
	report := Run(context.Background(), path)
	for _, c := range report.Checks {
		if c.Name == "gpu" {
			if c.Status != StatusOK {
				t.Fatalf("gpu check = %+v", c)
			}
			if !strings.Contains(c.Detail, "gpu0(NVIDIA RTX A4500): 17391/20470MB free") || !strings.Contains(c.Detail, "gpu1(NVIDIA GeForce GTX 1660 SUPER): 5761/6144MB free") {
				t.Fatalf("gpu detail = %q", c.Detail)
			}
			return
		}
	}
	t.Fatalf("gpu check missing: %+v", report.Checks)
}
