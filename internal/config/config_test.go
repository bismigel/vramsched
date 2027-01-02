package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadExampleConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatalf("Load example config: %v", err)
	}
	if cfg.Server.ListenAddr != ":8080" {
		t.Errorf("listen_addr = %q, want :8080", cfg.Server.ListenAddr)
	}
	if len(cfg.Models) != 5 {
		t.Fatalf("len(models) = %d, want 5", len(cfg.Models))
	}
	if cfg.Server.SSEKeepaliveInterval.Duration() != 5*time.Second {
		t.Errorf("sse_keepalive_interval = %v, want 5s", cfg.Server.SSEKeepaliveInterval)
	}
	podModel := cfg.Models[4]
	if podModel.Name != "qwen2.5-7b-cuda-pod" || podModel.Template != "llama-cuda-pod" {
		t.Fatalf("pod model = %+v", podModel)
	}
	if podModel.K8sPod == nil || podModel.K8sPod.Image != "ghcr.io/ggml-org/llama.cpp:server-cuda" || podModel.K8sPod.RuntimeClass != "nvidia" || len(podModel.K8sPod.VolumeMounts) != 1 {
		t.Fatalf("resolved k8s_pod = %+v", podModel.K8sPod)
	}
	if !cfg.Models[3].Pinned {
		t.Error("pinned engine model should have Pinned == true")
	}
	if got := cfg.Models[0].Mock.WakeDelay.Duration(); got.String() != "250ms" {
		t.Errorf("wake_delay = %v, want 250ms", got)
	}
}

func TestParseAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":9000"
models:
  - name: m1
    engine: mock
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Observability.ServiceName != "vramsched" {
		t.Errorf("service_name = %q", cfg.Observability.ServiceName)
	}
	if cfg.Observability.MetricsPath != "/metrics" {
		t.Errorf("metrics_path = %q", cfg.Observability.MetricsPath)
	}
	if cfg.Models[0].IdleTTL.Duration().String() != "5m0s" {
		t.Errorf("idle_ttl = %v", cfg.Models[0].IdleTTL)
	}
	if cfg.Models[0].StartupTimeout.Duration().String() != "2m0s" {
		t.Errorf("startup_timeout = %v", cfg.Models[0].StartupTimeout)
	}
}

func TestParseConfigWatch(t *testing.T) {
	tests := []struct {
		name         string
		yaml         string
		wantEnabled  bool
		wantInterval time.Duration
		wantErr      string
	}{
		{
			name:         "absent defaults to disabled and two seconds",
			yaml:         "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n",
			wantInterval: 2 * time.Second,
		},
		{
			name:         "enabled with default interval",
			yaml:         "server:\n  listen_addr: ':8080'\n  config_watch: true\nmodels:\n  - name: m\n    engine: mock\n",
			wantEnabled:  true,
			wantInterval: 2 * time.Second,
		},
		{
			name:    "interval below minimum",
			yaml:    "server:\n  listen_addr: ':8080'\n  config_watch_interval: '100ms'\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "server.config_watch_interval",
		},
		{
			name:         "minimum interval",
			yaml:         "server:\n  listen_addr: ':8080'\n  config_watch_interval: '500ms'\nmodels:\n  - name: m\n    engine: mock\n",
			wantInterval: 500 * time.Millisecond,
		},
		{
			name:         "explicit default interval",
			yaml:         "server:\n  listen_addr: ':8080'\n  config_watch_interval: '2s'\nmodels:\n  - name: m\n    engine: mock\n",
			wantInterval: 2 * time.Second,
		},
		{
			name:    "unknown server field still rejected",
			yaml:    "server:\n  listen_addr: ':8080'\n  config_watch_typo: true\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "field config_watch_typo not found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tt.yaml))
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("Parse succeeded, want error containing %q", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %q, want substring %q", err.Error(), tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if cfg.Server.ConfigWatch != tt.wantEnabled {
				t.Errorf("config_watch = %t, want %t", cfg.Server.ConfigWatch, tt.wantEnabled)
			}
			if got := cfg.Server.ConfigWatchInterval.Duration(); got != tt.wantInterval {
				t.Errorf("config_watch_interval = %v, want %v", got, tt.wantInterval)
			}
		})
	}
}

func TestParseRejectsInvalidConfigs(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "empty",
			yaml:    "   \n",
			wantErr: "empty configuration",
		},
		{
			name:    "unknown top-level field",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\nbogus: 1\n",
			wantErr: "field bogus not found",
		},
		{
			name:    "unknown model field",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    frobnicate: true\n",
			wantErr: "field frobnicate not found",
		},
		{
			name:    "multiple documents",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n---\nserver:\n  listen_addr: ':8081'\n",
			wantErr: "exactly one YAML document",
		},
		{
			name:    "missing listen addr",
			yaml:    "models:\n  - name: m\n    engine: mock\n",
			wantErr: "server.listen_addr is required",
		},
		{
			name:    "no models",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels: []\n",
			wantErr: "at least one model",
		},
		{
			name:    "missing model name",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - engine: mock\n",
			wantErr: "name is required",
		},
		{
			name:    "duplicate model name",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n  - name: m\n    engine: mock\n",
			wantErr: "duplicate model name",
		},
		{
			name:    "unknown engine",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: tensorrt\n",
			wantErr: "unknown engine",
		},
		{
			name:    "bad duration",
			yaml:    "server:\n  listen_addr: ':8080'\n  shutdown_timeout: soon\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "invalid duration",
		},
		{
			name:    "empty duration",
			yaml:    "server:\n  listen_addr: ':8080'\n  shutdown_timeout: ''\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "duration must not be empty",
		},
		{
			name:    "negative vram",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    vram_mb: -1\n",
			wantErr: "vram_mb must be >= 0",
		},
		{
			name:    "negative mock delay",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    mock:\n      wake_delay: -1s\n",
			wantErr: "wake_delay must be >= 0",
		},
		{
			name:    "mock with endpoint",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    endpoint: http://example:8000\n",
			wantErr: "does not support endpoint",
		},
		{
			name:    "vllm missing endpoint",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: vllm_sleep\n",
			wantErr: "endpoint is required",
		},
		{
			name:    "vllm bad scheme",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: vllm_sleep\n    endpoint: ftp://example:8000\n",
			wantErr: "must use http or https",
		},
		{
			name:    "vllm with mock settings",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: vllm_sleep\n    endpoint: http://example:8000\n    mock:\n      wake_delay: 1s\n",
			wantErr: "mock settings are only valid",
		},
		{
			name:    "process missing command",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: process\n",
			wantErr: "command is required",
		},
		{
			name:    "pinned with null endpoint",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: pinned\n    pinned: true\n",
			wantErr: "endpoint is required",
		},
		{
			name:    "pinned false on pinned engine",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: pinned\n    endpoint: http://example:8000\n",
			wantErr: "requires pinned: true",
		},
		{
			name:    "pinned flag on mock",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    pinned: true\n",
			wantErr: "pinned is only valid",
		},
		{
			name:    "bad otlp endpoint",
			yaml:    "server:\n  listen_addr: ':8080'\nobservability:\n  otlp_endpoint: not-a-url\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "must use http or https",
		},
		{
			name:    "bad metrics path",
			yaml:    "server:\n  listen_addr: ':8080'\nobservability:\n  metrics_path: metrics\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "must be an absolute path",
		},
		{
			name:    "empty node selector key",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    node_selector:\n      '': gpu\n",
			wantErr: "node_selector keys and values must not be empty",
		},
		{
			name:    "zero idle ttl",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    idle_ttl: 0s\n",
			wantErr: "idle_ttl must be > 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil {
				t.Fatalf("Parse succeeded, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("Load succeeded for missing file")
	}
}

func TestLoadWritesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Models[0].Name != "m" {
		t.Fatalf("model name = %q", cfg.Models[0].Name)
	}
}

func TestParseV2Defaults(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
models:
  - name: m1
    engine: mock
    idle_ttl: 3m
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Server.MaxJSONBodyMB != 32 || cfg.Server.MaxMultipartBodyMB != 256 {
		t.Fatalf("body limits = %d/%d", cfg.Server.MaxJSONBodyMB, cfg.Server.MaxMultipartBodyMB)
	}
	if cfg.Scheduler.EvictionReleaseTimeout.Duration().String() != "15s" {
		t.Errorf("eviction_release_timeout = %v", cfg.Scheduler.EvictionReleaseTimeout)
	}
	if cfg.Telemetry.CacheTTL.Duration().String() != "250ms" {
		t.Errorf("cache_ttl = %v", cfg.Telemetry.CacheTTL)
	}
	if !cfg.Scheduler.CancelOrphanWakesEnabled() {
		t.Error("cancel_orphan_wakes default should be true")
	}
	if cfg.Models[0].SleepL2TTL.Duration() != cfg.Models[0].IdleTTL.Duration() {
		t.Errorf("sleep_l2_ttl = %v, want idle_ttl %v", cfg.Models[0].SleepL2TTL, cfg.Models[0].IdleTTL)
	}
	if !cfg.Models[0].ReloadOnUnknownSleepEnabled() {
		t.Error("reload_on_unknown_sleep default helper should be true")
	}
}

func TestParseV2Validation(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "literal secret rejected as api_keys_env",
			yaml:    "server:\n  listen_addr: ':8080'\n  auth:\n    api_keys_env: 'Bearer sk-123'\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "must be an environment variable name",
		},
		{
			name:    "literal secret rejected as admin_token_env",
			yaml:    "server:\n  listen_addr: ':8080'\n  auth:\n    admin_token_env: 'secret-with-dash'\nmodels:\n  - name: m\n    engine: mock\n",
			wantErr: "must be an environment variable name",
		},
		{
			name:    "alias collides with model name",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: a\n    engine: mock\n  - name: b\n    engine: mock\n    aliases: [a]\n",
			wantErr: "collides with a model name",
		},
		{
			name:    "duplicate alias across models",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: a\n    engine: mock\n    aliases: [fast]\n  - name: b\n    engine: mock\n    aliases: [fast]\n",
			wantErr: "already used by model",
		},
		{
			name:    "duplicate gpu index",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    gpu: '0,0'\n",
			wantErr: "duplicate GPU index",
		},
		{
			name:    "negative gpu index",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    gpu: '-1'\n",
			wantErr: "invalid gpu selector",
		},
		{
			name:    "empty gpu name selector",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    gpu: 'name:'\n",
			wantErr: "gpu name selector must not be empty",
		},
		{
			name:    "k8s_pod missing block",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: k8s_pod\n",
			wantErr: "k8s_pod block is required",
		},
		{
			name:    "k8s_pod missing image",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: k8s_pod\n    k8s_pod:\n      container_port: 8000\n",
			wantErr: "k8s_pod.image is required",
		},
		{
			name:    "k8s_pod volume mount both pvc and hostPath",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: k8s_pod\n    k8s_pod:\n      image: img\n      volume_mounts:\n        - name: v\n          pvc_name: p\n          host_path: /h\n          mount_path: /data\n",
			wantErr: "exactly one of pvc_name, host_path, or empty_dir",
		},
		{
			name:    "k8s_pod block on process rejected",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: process\n    command: [/bin/true]\n    k8s_pod:\n      image: img\n",
			wantErr: "k8s_pod settings are only valid",
		},
		{
			name:    "reload_on_unknown_sleep on process rejected",
			yaml:    "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: process\n    command: [/bin/true]\n    reload_on_unknown_sleep: true\n",
			wantErr: "reload_on_unknown_sleep is only valid",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			if err == nil {
				t.Fatalf("Parse succeeded, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestParseV2ValidConfigs(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
  auth:
    api_keys_env: VRAMSCHED_API_KEYS
    admin_token_env: VRAMSCHED_ADMIN_TOKEN
cluster:
  auth_token_env: VRAMSCHED_CLUSTER_TOKEN
models:
  - name: m0
    engine: mock
    gpu: "0"
    aliases: [fast]
  - name: m1
    engine: k8s_pod
    gpu: "name:A4500"
    upstream_model: upstream-m1
    vram_mb: 4096
    k8s_pod:
      image: llama-server:latest
      runtime_class: nvidia
      container_port: 8000
      volume_mounts:
        - name: models
          pvc_name: models
          mount_path: /models
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Models[1].K8sPod.Namespace != "default" || cfg.Models[1].K8sPod.PodNamePrefix == "" {
		t.Fatalf("k8s_pod defaults = %+v", cfg.Models[1].K8sPod)
	}
}

func TestParseAPIKeyEnvValidation(t *testing.T) {
	base := "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: pinned\n    pinned: true\n    endpoint: http://example:8000\n"
	cfg, err := Parse([]byte(base + "    api_key_env: GAMING_API_KEY\n"))
	if err != nil {
		t.Fatalf("valid api_key_env rejected: %v", err)
	}
	if cfg.Models[0].APIKeyEnv != "GAMING_API_KEY" {
		t.Fatalf("api_key_env = %q", cfg.Models[0].APIKeyEnv)
	}
	if _, err := Parse([]byte(base + "    api_key_env: 'Bearer sk-123'\n")); err == nil || !strings.Contains(err.Error(), "environment variable name") {
		t.Fatalf("literal api_key_env error = %v", err)
	}
}

func TestParseModesValidation(t *testing.T) {
	base := `server:
  listen_addr: ":8080"
models:
  - name: qwen
    engine: mock
  - name: glimmer
    engine: mock
  - name: pin
    engine: pinned
    pinned: true
    endpoint: http://example:8000
`
	valid := base + `modes:
  a4500:
    alias: local-a4500
    default: qwen
    options:
      qwen: qwen
      glimmer: glimmer
`
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatalf("valid modes rejected: %v", err)
	}
	if cfg.Modes["a4500"].Default != "qwen" || cfg.Modes["a4500"].Options["glimmer"] != "glimmer" {
		t.Fatalf("modes parsed wrong: %+v", cfg.Modes)
	}

	badCases := []struct {
		name    string
		extra   string
		wantErr string
	}{
		{"missing default", "modes:\n  a4500:\n    options:\n      qwen: qwen\n", "default option is required"},
		{"unknown default", "modes:\n  a4500:\n    default: nope\n    options:\n      qwen: qwen\n", "is not in options"},
		{"unknown model ref", "modes:\n  a4500:\n    default: qwen\n    options:\n      qwen: missing\n", "unknown model"},
		{"pinned model ref", "modes:\n  a4500:\n    default: pin\n    options:\n      pin: pin\n", "pinned model"},
		{"mode name collides", "modes:\n  qwen:\n    default: a\n    options:\n      a: glimmer\n", "name collides"},
		{"alias collides model alias", base + "    aliases: [fast]\n" + "modes:\n  a4500:\n    alias: fast\n    default: qwen\n    options:\n      qwen: qwen\n", "alias \"fast\" collides"},
		{"no options", "modes:\n  a4500:\n    default: qwen\n    options: {}\n", "at least one option"},
		{"reserved off option", "modes:\n  a4500:\n    default: qwen\n    options:\n      qwen: qwen\n      off: glimmer\n", "reserved for unloading"},
		{"model shared by two modes", "modes:\n  m1:\n    default: a\n    options:\n      a: qwen\n  m2:\n    default: b\n    options:\n      b: qwen\n", "already owned by mode"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			yaml := base + tc.extra
			if tc.name == "alias collides model alias" {
				yaml = `server:
  listen_addr: ":8080"
models:
  - name: qwen
    engine: mock
    aliases: [fast]
  - name: glimmer
    engine: mock
modes:
  a4500:
    alias: fast
    default: qwen
    options:
      qwen: qwen
`
			}
			_, err := Parse([]byte(yaml))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestParseHardenedModeAndK8sFields(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
scheduler:
  mode_state_file: /var/lib/vramsched/modes.json
models:
  - name: qwen
    engine: k8s_pod
    default_params:
      temperature: 0.7
      top_p: 0.8
    warmup:
      path: /completion
      body: '{"prompt":"hi"}'
    k8s_pod:
      image: llama:latest
      resources:
        requests:
          memory: 13Gi
          nvidia.com/gpu: "1"
        limits:
          memory: 18Gi
          nvidia.com/gpu: "1"
  - name: glimmer
    engine: mock
modes:
  a4500:
    alias: local-a4500
    default: qwen
    keep_warm: true
    auto_wake: true
    options:
      qwen: qwen
      glimmer: glimmer
`))
	if err != nil {
		t.Fatalf("Parse valid hardened config: %v", err)
	}
	if !cfg.Modes["a4500"].KeepWarmEnabled() || !cfg.Modes["a4500"].AutoWakeEnabled() {
		t.Fatalf("mode flags = %+v", cfg.Modes["a4500"])
	}
	if !cfg.Models[0].K8sPod.AdoptRunningEnabled() {
		t.Fatal("expected adopt_running to default to true")
	}
	if cfg.Models[0].K8sPod.Resources.Requests["nvidia.com/gpu"] != "1" {
		t.Fatalf("resources = %+v", cfg.Models[0].K8sPod.Resources)
	}
	if cfg.Models[0].Warmup.Method != "POST" || cfg.Models[0].Warmup.Timeout.Duration() != 2*time.Minute {
		t.Fatalf("warmup defaults = %+v", cfg.Models[0].Warmup)
	}

	if _, err := Parse([]byte(`
server:
  listen_addr: ":8080"
models:
  - name: m
    engine: mock
    default_params:
      model: forbidden
`)); err == nil || !strings.Contains(err.Error(), "must not set \"model\"") {
		t.Fatalf("default_params model error = %v", err)
	}

	if _, err := Parse([]byte(`
server:
  listen_addr: ":8080"
models:
  - name: m
    engine: mock
    warmup:
      path: relative
`)); err == nil || !strings.Contains(err.Error(), "must start with /") {
		t.Fatalf("warmup bad path error = %v", err)
	}
}
