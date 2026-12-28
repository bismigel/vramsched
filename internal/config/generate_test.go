package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/telemetry"
)

func TestGenerateWithTwoGPUs(t *testing.T) {
	csv := "0, GPU-00000000-0000-0000-0000-000000000000, NVIDIA RTX A4500, 20480, 0, 20480\n" +
		"1, GPU-11111111-1111-1111-1111-111111111111, GTX 1660 SUPER, 6144, 0, 6144\n"
	runner := func(_ context.Context, name string, args ...string) ([]byte, error) {
		if !strings.Contains(strings.Join(args, " "), "--query-gpu") {
			return nil, os.ErrInvalid
		}
		return []byte(csv), nil
	}
	// Stub the command runner through the real telemetry collector parsing path.
	snap, err := (&telemetry.NvidiaCollector{Runner: runner}).Collect(context.Background())
	if err != nil {
		t.Fatalf("collect with stub runner: %v", err)
	}
	probe := ProbeResult{MemAvailableMB: 42000, MemTotalMB: 64000}
	for _, g := range snap.GPUs {
		probe.GPUs = append(probe.GPUs, GPUInfo{Index: g.Index, Name: g.Name, TotalMB: g.VRAMTotalMB})
	}
	if len(probe.GPUs) != 2 {
		t.Fatalf("probe GPUs = %d, want 2", len(probe.GPUs))
	}

	data, err := Generate(probe)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	out := string(data)
	for _, want := range []string{
		"MemAvailable 42000 MB",
		"# modes:",
		"vllm_sleep",
		"engine: process",
		"k8s_pod",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("generated config missing %q", want)
		}
	}

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load generated config: %v\n%s", err, out)
	}
	if cfg.Telemetry.GPU != "auto" {
		t.Errorf("telemetry.gpu = %q, want auto", cfg.Telemetry.GPU)
	}
	if len(cfg.Models) != 2 {
		t.Fatalf("len(models) = %d, want 2", len(cfg.Models))
	}
	tests := []struct {
		name string
		gpu  string
		vram int64
	}{
		{"mock-gpu0", "0", 19968},
		{"mock-gpu1", "1", 5632},
	}
	for i, tc := range tests {
		m := cfg.Models[i]
		if m.Name != tc.name || m.Engine != EngineMock || m.GPU != tc.gpu {
			t.Errorf("model[%d] = name=%q engine=%q gpu=%q, want %q/mock/%q", i, m.Name, m.Engine, m.GPU, tc.name, tc.gpu)
		}
		if m.VramMB != tc.vram || m.HostRAMMB != tc.vram {
			t.Errorf("%s vram/host = %d/%d, want %d/%d", tc.name, m.VramMB, m.HostRAMMB, tc.vram, tc.vram)
		}
		if m.IdleTTL.Duration() != 5*time.Minute {
			t.Errorf("%s idle_ttl = %v, want 5m", tc.name, m.IdleTTL)
		}
		if m.Mock.WakeDelay.Duration() != 250*time.Millisecond {
			t.Errorf("%s wake_delay = %v, want 250ms", tc.name, m.Mock.WakeDelay)
		}
	}
}

func TestGenerateGPUless(t *testing.T) {
	data, err := Generate(ProbeResult{MemAvailableMB: 8000, MemTotalMB: 16000})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse generated GPU-less config: %v\n%s", err, data)
	}
	if cfg.Telemetry.GPU != "none" {
		t.Errorf("telemetry.gpu = %q, want none", cfg.Telemetry.GPU)
	}
	if len(cfg.Models) != 1 {
		t.Fatalf("len(models) = %d, want 1", len(cfg.Models))
	}
	m := cfg.Models[0]
	if m.Name != "local-mock" || m.Engine != EngineMock || m.GPU != "auto" || m.VramMB != 4096 {
		t.Errorf("local-mock = %+v", m)
	}
	if m.HostRAMMB != 4096 {
		t.Errorf("local-mock host_ram_mb = %d, want 4096", m.HostRAMMB)
	}
	if !strings.Contains(string(data), "MemAvailable 8000 MB") {
		t.Errorf("generated GPU-less config missing MemAvailable header comment")
	}
}

func TestBudgetMB(t *testing.T) {
	tests := []struct {
		total int64
		want  int64
	}{
		{20480, 19968},
		{6144, 5632},
		{1024, 512},
		{512, 512},
		{300, 512},
		{0, 512},
		{8192, 7680},
	}
	for _, tc := range tests {
		if got := BudgetMB(tc.total); got != tc.want {
			t.Errorf("BudgetMB(%d) = %d, want %d", tc.total, got, tc.want)
		}
	}
}
