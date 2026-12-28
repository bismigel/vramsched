package config

import (
	"testing"
	"time"
)

func TestDemoConfig(t *testing.T) {
	cfg := DemoConfig()
	if !cfg.Demo {
		t.Error("Demo = false, want true")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DemoConfig does not pass validation: %v", err)
	}

	if cfg.Server.ListenAddr != ":8080" {
		t.Errorf("server.listen_addr = %q, want :8080", cfg.Server.ListenAddr)
	}
	if cfg.Server.MaxJSONBodyMB != 32 || cfg.Server.MaxMultipartBodyMB != 256 {
		t.Errorf("body limits = %d/%d, want 32/256", cfg.Server.MaxJSONBodyMB, cfg.Server.MaxMultipartBodyMB)
	}
	if got := cfg.Server.SSEKeepaliveInterval.Duration(); got != 5*time.Second {
		t.Errorf("sse_keepalive_interval = %v, want 5s", got)
	}
	if cfg.Observability.ServiceName != "vramsched" || cfg.Observability.MetricsPath != "/metrics" {
		t.Errorf("observability defaults = %q/%q", cfg.Observability.ServiceName, cfg.Observability.MetricsPath)
	}

	if cfg.Telemetry.GPU != "none" {
		t.Errorf("telemetry.gpu = %q, want none", cfg.Telemetry.GPU)
	}
	if cfg.Telemetry.RequireTelemetry {
		t.Error("telemetry.require_telemetry = true, want false")
	}

	if got := cfg.Scheduler.SweepInterval.Duration(); got != 5*time.Second {
		t.Errorf("scheduler.sweep_interval = %v, want 5s", got)
	}
	if cfg.Scheduler.SafetyMarginMB != 0 {
		t.Errorf("scheduler.safety_margin_mb = %d, want 0", cfg.Scheduler.SafetyMarginMB)
	}
	if cfg.Scheduler.MaxQueueDepth != 8 {
		t.Errorf("scheduler.max_queue_depth = %d, want 8", cfg.Scheduler.MaxQueueDepth)
	}
	if got := cfg.Scheduler.MinActiveDuration.Duration(); got != 0 {
		t.Errorf("scheduler.min_active_duration = %v, want 0s", got)
	}
	if !cfg.Scheduler.CancelOrphanWakesEnabled() {
		t.Error("scheduler.cancel_orphan_wakes = false, want true")
	}
	if got := cfg.Scheduler.EvictionPollInterval.Duration(); got != 250*time.Millisecond {
		t.Errorf("scheduler.eviction_poll_interval = %v, want default 250ms", got)
	}

	if len(cfg.Models) != 2 {
		t.Fatalf("len(models) = %d, want 2", len(cfg.Models))
	}
	small := cfg.Models[0]
	if small.Name != "demo-small" || small.Engine != EngineMock {
		t.Errorf("model[0] = %q/%q", small.Name, small.Engine)
	}
	if small.VramMB != 2048 || small.HostRAMMB != 2048 {
		t.Errorf("demo-small vram/host = %d/%d", small.VramMB, small.HostRAMMB)
	}
	if small.IdleTTL.Duration() != 30*time.Second || small.StartupTimeout.Duration() != 30*time.Second {
		t.Errorf("demo-small idle/startup = %v/%v", small.IdleTTL, small.StartupTimeout)
	}
	if small.GPU != "auto" {
		t.Errorf("demo-small gpu = %q, want auto", small.GPU)
	}
	if len(small.Aliases) != 1 || small.Aliases[0] != "small" {
		t.Errorf("demo-small aliases = %v", small.Aliases)
	}
	if small.Mock.WakeDelay.Duration() != 750*time.Millisecond ||
		small.Mock.SleepDelay.Duration() != 150*time.Millisecond ||
		small.Mock.StreamTokenDelay.Duration() != 10*time.Millisecond {
		t.Errorf("demo-small mock = %+v", small.Mock)
	}

	large := cfg.Models[1]
	if large.Name != "demo-large" || large.Engine != EngineMock {
		t.Errorf("model[1] = %q/%q", large.Name, large.Engine)
	}
	if large.VramMB != 6144 || large.HostRAMMB != 6144 {
		t.Errorf("demo-large vram/host = %d/%d", large.VramMB, large.HostRAMMB)
	}
	if large.IdleTTL.Duration() != 30*time.Second || large.StartupTimeout.Duration() != 30*time.Second {
		t.Errorf("demo-large idle/startup = %v/%v", large.IdleTTL, large.StartupTimeout)
	}
	if large.GPU != "auto" {
		t.Errorf("demo-large gpu = %q, want auto", large.GPU)
	}
	if len(large.Aliases) != 1 || large.Aliases[0] != "large" {
		t.Errorf("demo-large aliases = %v", large.Aliases)
	}
	if large.Mock.WakeDelay.Duration() != 2500*time.Millisecond ||
		large.Mock.SleepDelay.Duration() != 200*time.Millisecond ||
		large.Mock.StreamTokenDelay.Duration() != 20*time.Millisecond {
		t.Errorf("demo-large mock = %+v", large.Mock)
	}

	mode, ok := cfg.Modes["demo"]
	if !ok {
		t.Fatal("modes[demo] missing")
	}
	if mode.Alias != "local-demo" || mode.Default != "small" {
		t.Errorf("mode demo alias/default = %q/%q", mode.Alias, mode.Default)
	}
	if !mode.KeepWarmEnabled() {
		t.Error("mode demo keep_warm = false, want true")
	}
	if len(mode.Options) != 2 || mode.Options["small"] != "demo-small" || mode.Options["large"] != "demo-large" {
		t.Errorf("mode demo options = %v", mode.Options)
	}
}
