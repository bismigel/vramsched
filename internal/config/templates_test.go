package config

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestTemplatesScalarDurationBoolPrecedence(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  tpl:
    engine: vllm_sleep
    endpoint: http://tpl:8000
    vram_mb: 1000
    host_ram_mb: 1200
    idle_ttl: 1m
    sleep_l2_ttl: 30s
    startup_timeout: 1m
    shutdown_timeout: 1m
    health_path: /tplhealth
    gpu: "0"
    aliases: [tpl-alias]
    upstream_model: tpl-up
    api_key_env: TPL_KEY
    reload_on_unknown_sleep: true
    warmup:
      path: /tplwarm
      method: GET
      timeout: 30s
models:
  - name: m
    template: tpl
    endpoint: http://model:8000
    vram_mb: 2000
    idle_ttl: 2m
    startup_timeout: 3m
    reload_on_unknown_sleep: false
    warmup:
      path: /modelwarm
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	m := cfg.Models[0]
	if m.Template != "tpl" {
		t.Errorf("template = %q, want tpl", m.Template)
	}
	if _, ok := cfg.Templates["tpl"]; !ok {
		t.Error("templates map should stay populated")
	}
	if m.Engine != EngineVLLMSleep {
		t.Errorf("engine = %q, want inherited vllm_sleep", m.Engine)
	}
	if m.Endpoint != "http://model:8000" {
		t.Errorf("endpoint = %q, want model override", m.Endpoint)
	}
	if m.VramMB != 2000 || m.HostRAMMB != 1200 {
		t.Errorf("vram/host = %d/%d, want 2000/1200", m.VramMB, m.HostRAMMB)
	}
	if m.IdleTTL.Duration() != 2*time.Minute {
		t.Errorf("idle_ttl = %v, want model 2m", m.IdleTTL)
	}
	if m.SleepL2TTL.Duration() != 30*time.Second {
		t.Errorf("sleep_l2_ttl = %v, want template 30s", m.SleepL2TTL)
	}
	if m.StartupTimeout.Duration() != 3*time.Minute {
		t.Errorf("startup_timeout = %v, want model 3m", m.StartupTimeout)
	}
	if m.ShutdownTimeout.Duration() != time.Minute {
		t.Errorf("shutdown_timeout = %v, want template 1m", m.ShutdownTimeout)
	}
	if m.HealthPath != "/tplhealth" {
		t.Errorf("health_path = %q, want template", m.HealthPath)
	}
	if m.GPU != "0" {
		t.Errorf("gpu = %q, want template 0", m.GPU)
	}
	if !reflect.DeepEqual(m.Aliases, []string{"tpl-alias"}) {
		t.Errorf("aliases = %v, want template", m.Aliases)
	}
	if m.UpstreamModel != "tpl-up" || m.APIKeyEnv != "TPL_KEY" {
		t.Errorf("upstream/api_key_env = %q/%q", m.UpstreamModel, m.APIKeyEnv)
	}
	if m.ReloadOnUnknownSleep == nil || *m.ReloadOnUnknownSleep {
		t.Errorf("reload_on_unknown_sleep = %v, want false override", m.ReloadOnUnknownSleep)
	}
	if m.Warmup == nil {
		t.Fatal("warmup is nil")
	}
	// Warmup is replaced wholesale, so template method/timeout do not leak in.
	if m.Warmup.Path != "/modelwarm" || m.Warmup.Method != "POST" || m.Warmup.Timeout.Duration() != 2*time.Minute {
		t.Errorf("warmup = %+v, want model path with defaults", m.Warmup)
	}
}

func TestTemplatesPinnedTrueNotOverridableByFalse(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  pin:
    engine: pinned
    pinned: true
    endpoint: http://tpl:8000
models:
  - name: m
    template: pin
    pinned: false
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if !cfg.Models[0].Pinned {
		t.Error("pinned should remain true from template; zero value cannot override")
	}
}

func TestTemplatesMapUnion(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  p:
    engine: process
    command: [/bin/echo]
    env:
      A: tpl
      B: tpl
    node_selector:
      zone: tpl
      shared: tpl
    default_params:
      a: 1
      shared: tpl
      nested:
        x: tpl
models:
  - name: m
    template: p
    env:
      B: model
      C: model
    node_selector:
      shared: model
      y: model
    default_params:
      shared: model
      b: 2
      nested:
        y: model
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	m := cfg.Models[0]
	wantEnv := map[string]string{"A": "tpl", "B": "model", "C": "model"}
	if !reflect.DeepEqual(m.Env, wantEnv) {
		t.Errorf("env = %v, want %v", m.Env, wantEnv)
	}
	wantSelector := map[string]string{"zone": "tpl", "shared": "model", "y": "model"}
	if !reflect.DeepEqual(m.NodeSelector, wantSelector) {
		t.Errorf("node_selector = %v, want %v", m.NodeSelector, wantSelector)
	}
	if m.DefaultParams["a"] != 1 || m.DefaultParams["shared"] != "model" || m.DefaultParams["b"] != 2 {
		t.Errorf("default_params scalars = %v", m.DefaultParams)
	}
	// DefaultParams merges top-level keys only: model's nested map replaces.
	if !reflect.DeepEqual(m.DefaultParams["nested"], map[string]any{"y": "model"}) {
		t.Errorf("default_params nested = %v", m.DefaultParams["nested"])
	}
}

func TestTemplatesSliceReplace(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  p:
    engine: process
    command: [/bin/tpl, --x]
    aliases: [tpl1, tpl2]
models:
  - name: m1
    template: p
    command: [/bin/m1]
    aliases: [m1alias]
  - name: m2
    template: p
    command: [/bin/m2]
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if !reflect.DeepEqual(cfg.Models[0].Command, []string{"/bin/m1"}) {
		t.Errorf("m1 command = %v, want model replacement", cfg.Models[0].Command)
	}
	if !reflect.DeepEqual(cfg.Models[0].Aliases, []string{"m1alias"}) {
		t.Errorf("m1 aliases = %v, want model replacement", cfg.Models[0].Aliases)
	}
	if !reflect.DeepEqual(cfg.Models[1].Command, []string{"/bin/m2"}) {
		t.Errorf("m2 command = %v, want model replacement", cfg.Models[1].Command)
	}
	if !reflect.DeepEqual(cfg.Models[1].Aliases, []string{"tpl1", "tpl2"}) {
		t.Errorf("m2 aliases = %v, want template inherited", cfg.Models[1].Aliases)
	}
}

func TestTemplatesK8sPodFieldWiseMerge(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  pod:
    k8s_pod:
      namespace: tpl-ns
      image: tpl-image
      image_pull_policy: IfNotPresent
      command: [/tpl/cmd]
      args: [--tpl]
      env:
        KEEP: tpl
        SHARED: tpl
      container_port: 9000
      runtime_class: nvidia
      node_name: tpl-node
      service_account: tpl-sa
      labels:
        team: tpl
        shared: tpl
      volume_mounts:
        - name: tplvol
          pvc_name: tplpvc
          mount_path: /tpl
      resources:
        requests:
          cpu: "1"
        limits:
          memory: 1Gi
      adopt_running: true
      gpu_env_var: TPL_GPU
models:
  - name: m1
    engine: k8s_pod
    template: pod
    k8s_pod:
      image: model-image
      command: [/model/cmd]
      env:
        SHARED: model
        NEW: model
      container_port: 8000
      labels:
        shared: model
        extra: model
      volume_mounts:
        - name: modelvol
          pvc_name: modelpvc
          mount_path: /models
      resources:
        requests:
          cpu: "4"
      adopt_running: false
  - name: m2
    engine: k8s_pod
    template: pod
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	p := cfg.Models[0].K8sPod
	if p == nil {
		t.Fatal("m1 k8s_pod is nil")
	}
	if p.Namespace != "tpl-ns" || p.Image != "model-image" || p.ImagePullPolicy != "IfNotPresent" {
		t.Errorf("basic k8s fields = %+v", p)
	}
	if !reflect.DeepEqual(p.Command, []string{"/model/cmd"}) {
		t.Errorf("command = %v, want model replacement", p.Command)
	}
	if !reflect.DeepEqual(p.Args, []string{"--tpl"}) {
		t.Errorf("args = %v, want template inherited", p.Args)
	}
	if !reflect.DeepEqual(p.Env, map[string]string{"KEEP": "tpl", "SHARED": "model", "NEW": "model"}) {
		t.Errorf("env = %v", p.Env)
	}
	if p.ContainerPort != 8000 || p.RuntimeClass != "nvidia" || p.NodeName != "tpl-node" || p.ServiceAccount != "tpl-sa" {
		t.Errorf("port/runtime/node/sa = %d/%q/%q/%q", p.ContainerPort, p.RuntimeClass, p.NodeName, p.ServiceAccount)
	}
	if !reflect.DeepEqual(p.Labels, map[string]string{"team": "tpl", "shared": "model", "extra": "model"}) {
		t.Errorf("labels = %v", p.Labels)
	}
	wantMounts := []K8sVolumeMount{{Name: "modelvol", PVCName: "modelpvc", MountPath: "/models"}}
	if !reflect.DeepEqual(p.VolumeMounts, wantMounts) {
		t.Errorf("volume_mounts = %+v, want model replacement", p.VolumeMounts)
	}
	if p.Resources == nil || !reflect.DeepEqual(p.Resources.Requests, map[string]string{"cpu": "4"}) || p.Resources.Limits != nil {
		t.Errorf("resources = %+v, want model wholesale replacement", p.Resources)
	}
	if p.AdoptRunning == nil || *p.AdoptRunning {
		t.Errorf("adopt_running = %v, want false override", p.AdoptRunning)
	}
	if p.GPUEnvVar != "TPL_GPU" {
		t.Errorf("gpu_env_var = %q, want template", p.GPUEnvVar)
	}

	// Model with no k8s_pod block inherits a deep copy of the template's.
	p2 := cfg.Models[1].K8sPod
	if p2 == nil || p2.Image != "tpl-image" || p2.Namespace != "tpl-ns" || p2.ContainerPort != 9000 {
		t.Errorf("m2 k8s_pod = %+v, want template copy", p2)
	}
	if p2 == p || p2 == cfg.Templates["pod"].K8sPod {
		t.Error("m2 k8s_pod should be a distinct copy")
	}
}

func TestTemplatesDeepCopy(t *testing.T) {
	t.Run("top-level collections", func(t *testing.T) {
		cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  t:
    engine: process
    command: [/bin/echo]
    env:
      A: tpl
    node_selector:
      zone: tpl
    default_params:
      nested:
        k: tpl
models:
  - name: m1
    template: t
  - name: m2
    template: t
`))
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		m1, m2 := &cfg.Models[0], &cfg.Models[1]
		m1.Command[0] = "changed"
		m1.Env["A"] = "changed"
		m1.NodeSelector["zone"] = "changed"
		m1.DefaultParams["nested"].(map[string]any)["k"] = "changed"

		if m2.Command[0] != "/bin/echo" || m2.Env["A"] != "tpl" || m2.NodeSelector["zone"] != "tpl" {
			t.Errorf("sibling m2 mutated: cmd=%v env=%v selector=%v", m2.Command, m2.Env, m2.NodeSelector)
		}
		if m2.DefaultParams["nested"].(map[string]any)["k"] != "tpl" {
			t.Errorf("sibling m2 default_params mutated: %v", m2.DefaultParams)
		}
		tpl := cfg.Templates["t"]
		if tpl.Command[0] != "/bin/echo" || tpl.Env["A"] != "tpl" || tpl.NodeSelector["zone"] != "tpl" {
			t.Errorf("template mutated: cmd=%v env=%v selector=%v", tpl.Command, tpl.Env, tpl.NodeSelector)
		}
		// Templates are copied by value out of the map, so inspect the stored copy.
		stored := cfg.Templates["t"]
		storedDefault := stored.DefaultParams["nested"].(map[string]any)
		if storedDefault["k"] != "tpl" {
			t.Errorf("template default_params mutated: %v", stored.DefaultParams)
		}
	})

	t.Run("k8s_pod fields", func(t *testing.T) {
		cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  k:
    k8s_pod:
      image: img
      env:
        A: tpl
      labels:
        team: tpl
      volume_mounts:
        - name: v
          pvc_name: pvc
          mount_path: /tpl
      resources:
        requests:
          cpu: "1"
      adopt_running: true
models:
  - name: m1
    engine: k8s_pod
    template: k
  - name: m2
    engine: k8s_pod
    template: k
`))
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		m1, m2 := cfg.Models[0].K8sPod, cfg.Models[1].K8sPod
		m1.Env["A"] = "changed"
		m1.Labels["team"] = "changed"
		m1.VolumeMounts[0].MountPath = "/changed"
		m1.Resources.Requests["cpu"] = "4"
		*m1.AdoptRunning = false

		if m2.Env["A"] != "tpl" || m2.Labels["team"] != "tpl" || m2.VolumeMounts[0].MountPath != "/tpl" ||
			m2.Resources.Requests["cpu"] != "1" || !*m2.AdoptRunning {
			t.Errorf("sibling m2 k8s_pod mutated: %+v", m2)
		}
		stored := cfg.Templates["k"].K8sPod
		if stored.Env["A"] != "tpl" || stored.Labels["team"] != "tpl" || stored.VolumeMounts[0].MountPath != "/tpl" ||
			stored.Resources.Requests["cpu"] != "1" || !*stored.AdoptRunning {
			t.Errorf("template k8s_pod mutated: %+v", stored)
		}
	})
}

func TestTemplatesUnknownRefErrorNamesModelAndTemplate(t *testing.T) {
	_, err := Parse([]byte(`
server:
  listen_addr: ":8080"
models:
  - name: m
    engine: mock
    template: missing
`))
	if err == nil {
		t.Fatal("Parse succeeded, want unknown template error")
	}
	want := `model "m" references unknown template "missing"`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %q, want substring %q", err.Error(), want)
	}
}

func TestTemplatesNestingRejected(t *testing.T) {
	_, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  outer:
    template: inner
  inner:
    engine: mock
models:
  - name: m
    engine: mock
`))
	if err == nil {
		t.Fatal("Parse succeeded, want nesting error")
	}
	want := `templates["outer"]: template field is not allowed in a template`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %q, want substring %q", err.Error(), want)
	}
}

func TestTemplatesUnknownFieldRejected(t *testing.T) {
	_, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  t:
    bogus_field: 1
models:
  - name: m
    engine: mock
`))
	if err == nil {
		t.Fatal("Parse succeeded, want unknown field error")
	}
	if !strings.Contains(err.Error(), "field bogus_field not found") {
		t.Fatalf("error = %q, want unknown field error", err.Error())
	}
}

func TestTemplatesMockFieldWiseMerge(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
templates:
  t:
    engine: mock
    mock:
      wake_delay: 100ms
      sleep_delay: 200ms
      stream_token_delay: 300ms
models:
  - name: m
    template: t
    mock:
      wake_delay: 1s
      stream_token_delay: 0s
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	m := cfg.Models[0].Mock
	if m.WakeDelay.Duration() != time.Second {
		t.Errorf("wake_delay = %v, want model 1s", m.WakeDelay)
	}
	if m.SleepDelay.Duration() != 200*time.Millisecond {
		t.Errorf("sleep_delay = %v, want template 200ms", m.SleepDelay)
	}
	if !m.StreamTokenDelay.IsSet() || m.StreamTokenDelay.Duration() != 0 {
		t.Errorf("stream_token_delay = %v (set=%v), want explicit model 0s", m.StreamTokenDelay, m.StreamTokenDelay.IsSet())
	}
}

func TestParseDemoKeyRejected(t *testing.T) {
	_, err := Parse([]byte(`
server:
  listen_addr: ":8080"
demo: true
models:
  - name: m
    engine: mock
`))
	if err == nil {
		t.Fatal("Parse succeeded, want demo key rejected")
	}
	if !strings.Contains(err.Error(), "field demo not found") {
		t.Fatalf("error = %q, want demo field rejection", err.Error())
	}
}

func TestParseSSEKeepaliveInterval(t *testing.T) {
	base := "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n"

	t.Run("default 5s", func(t *testing.T) {
		cfg, err := Parse([]byte(base))
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		if cfg.Server.SSEKeepaliveInterval.Duration() != 5*time.Second {
			t.Fatalf("sse_keepalive_interval = %v, want default 5s", cfg.Server.SSEKeepaliveInterval)
		}
	})

	t.Run("0s disables", func(t *testing.T) {
		cfg, err := Parse([]byte("server:\n  listen_addr: ':8080'\n  sse_keepalive_interval: 0s\nmodels:\n  - name: m\n    engine: mock\n"))
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		if !cfg.Server.SSEKeepaliveInterval.IsSet() || cfg.Server.SSEKeepaliveInterval.Duration() != 0 {
			t.Fatalf("sse_keepalive_interval = %v (set=%v), want explicit 0s", cfg.Server.SSEKeepaliveInterval, cfg.Server.SSEKeepaliveInterval.IsSet())
		}
	})

	t.Run("explicit value", func(t *testing.T) {
		cfg, err := Parse([]byte("server:\n  listen_addr: ':8080'\n  sse_keepalive_interval: 2s\nmodels:\n  - name: m\n    engine: mock\n"))
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		if cfg.Server.SSEKeepaliveInterval.Duration() != 2*time.Second {
			t.Fatalf("sse_keepalive_interval = %v, want 2s", cfg.Server.SSEKeepaliveInterval)
		}
	})

	t.Run("negative rejected", func(t *testing.T) {
		_, err := Parse([]byte("server:\n  listen_addr: ':8080'\n  sse_keepalive_interval: -1s\nmodels:\n  - name: m\n    engine: mock\n"))
		if err == nil || !strings.Contains(err.Error(), "sse_keepalive_interval must be >= 0") {
			t.Fatalf("error = %v, want negative rejection", err)
		}
	})
}

func TestParsePreV3NoTemplatesUnchanged(t *testing.T) {
	cfg, err := Parse([]byte(`
server:
  listen_addr: ":8080"
  read_header_timeout: 10s
  shutdown_timeout: 15s
  max_json_body_mb: 32
  max_multipart_body_mb: 256
telemetry:
  gpu: auto
models:
  - name: m1
    engine: mock
    vram_mb: 4096
    idle_ttl: 3m
    mock:
      wake_delay: 250ms
  - name: m2
    engine: process
    command: [/bin/true]
    env:
      LOG: info
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Templates != nil {
		t.Errorf("Templates = %v, want nil for pre-v3 config", cfg.Templates)
	}
	if cfg.Models[0].Template != "" || cfg.Models[1].Template != "" {
		t.Errorf("Template fields set on pre-v3 config: %q/%q", cfg.Models[0].Template, cfg.Models[1].Template)
	}
	if cfg.Models[0].Name != "m1" || cfg.Models[0].IdleTTL.Duration() != 3*time.Minute ||
		cfg.Models[0].SleepL2TTL.Duration() != 3*time.Minute || cfg.Models[0].Mock.WakeDelay.Duration() != 250*time.Millisecond {
		t.Errorf("m1 parsed differently: %+v", cfg.Models[0])
	}
	if !reflect.DeepEqual(cfg.Models[1].Command, []string{"/bin/true"}) || cfg.Models[1].Env["LOG"] != "info" {
		t.Errorf("m2 parsed differently: cmd=%v env=%v", cfg.Models[1].Command, cfg.Models[1].Env)
	}
	if cfg.Server.SSEKeepaliveInterval.Duration() != 5*time.Second {
		t.Errorf("sse_keepalive_interval = %v, want default 5s", cfg.Server.SSEKeepaliveInterval)
	}
}

func TestParseK8sPodResourceClaims(t *testing.T) {
	const srv = "server:\n  listen_addr: ':8080'\n"

	// Valid: resource_claim_name reference
	yaml := srv + `models:
  - name: m
    engine: k8s_pod
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
          resource_claim_name: my-gpu-claim
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("valid resource_claim_name: %v", err)
	}
	rcs := cfg.Models[0].K8sPod.ResourceClaims
	if len(rcs) != 1 || rcs[0].Name != "gpu" || rcs[0].ResourceClaimName != "my-gpu-claim" || rcs[0].ResourceClaimTemplateName != "" {
		t.Fatalf("resource_claims = %+v", rcs)
	}

	// Valid: resource_claim_template_name reference
	yaml = srv + `models:
  - name: m
    engine: k8s_pod
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
          resource_claim_template_name: gpu-template
`
	cfg, err = Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("valid resource_claim_template_name: %v", err)
	}
	rcs = cfg.Models[0].K8sPod.ResourceClaims
	if len(rcs) != 1 || rcs[0].Name != "gpu" || rcs[0].ResourceClaimTemplateName != "gpu-template" || rcs[0].ResourceClaimName != "" {
		t.Fatalf("resource_claims = %+v", rcs)
	}

	// Invalid: both set
	yaml = srv + `models:
  - name: m
    engine: k8s_pod
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
          resource_claim_name: my-claim
          resource_claim_template_name: my-template
`
	_, err = Parse([]byte(yaml))
	if err == nil || !strings.Contains(err.Error(), "exactly one of resource_claim_name or resource_claim_template_name") {
		t.Fatalf("both set: err=%v", err)
	}

	// Invalid: neither set
	yaml = srv + `models:
  - name: m
    engine: k8s_pod
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
`
	_, err = Parse([]byte(yaml))
	if err == nil || !strings.Contains(err.Error(), "exactly one of resource_claim_name or resource_claim_template_name") {
		t.Fatalf("neither set: err=%v", err)
	}

	// Invalid: empty name
	yaml = srv + `models:
  - name: m
    engine: k8s_pod
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: ""
          resource_claim_name: my-claim
`
	_, err = Parse([]byte(yaml))
	if err == nil || !strings.Contains(err.Error(), "name is required") {
		t.Fatalf("empty name: err=%v", err)
	}

	// Invalid: duplicate name
	yaml = srv + `models:
  - name: m
    engine: k8s_pod
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
          resource_claim_name: claim-a
        - name: gpu
          resource_claim_name: claim-b
`
	_, err = Parse([]byte(yaml))
	if err == nil || !strings.Contains(err.Error(), "duplicate name") {
		t.Fatalf("duplicate name: err=%v", err)
	}
}

func TestParseHideInactiveModeModels(t *testing.T) {
	// Default: false
	cfg, err := Parse([]byte("server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.HideInactiveModeModels {
		t.Fatal("hide_inactive_mode_models default = true, want false")
	}

	// Explicit true
	cfg, err = Parse([]byte("server:\n  listen_addr: ':8080'\n  hide_inactive_mode_models: true\nmodels:\n  - name: m\n    engine: mock\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Server.HideInactiveModeModels {
		t.Fatal("hide_inactive_mode_models = false, want true")
	}

	// Explicit false
	cfg, err = Parse([]byte("server:\n  listen_addr: ':8080'\n  hide_inactive_mode_models: false\nmodels:\n  - name: m\n    engine: mock\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.HideInactiveModeModels {
		t.Fatal("hide_inactive_mode_models = true, want false")
	}
}

func TestParseTemplateMergesK8sPodResourceClaims(t *testing.T) {
	const srv = "server:\n  listen_addr: ':8080'\n"

	// Template claims are inherited when the model sets none.
	yaml := srv + `templates:
  t:
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
          resource_claim_name: tpl-claim
models:
  - name: m
    engine: k8s_pod
    template: t
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	rcs := cfg.Models[0].K8sPod.ResourceClaims
	if len(rcs) != 1 || rcs[0].Name != "gpu" || rcs[0].ResourceClaimName != "tpl-claim" {
		t.Fatalf("inherited resource_claims = %+v", rcs)
	}

	// Model-level claims replace the template slice wholesale.
	yaml = srv + `templates:
  t:
    k8s_pod:
      image: vllm:latest
      resource_claims:
        - name: gpu
          resource_claim_name: tpl-claim
models:
  - name: m
    engine: k8s_pod
    template: t
    k8s_pod:
      resource_claims:
        - name: mem
          resource_claim_template_name: mem-template
`
	cfg, err = Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	rcs = cfg.Models[0].K8sPod.ResourceClaims
	if len(rcs) != 1 || rcs[0].Name != "mem" || rcs[0].ResourceClaimTemplateName != "mem-template" {
		t.Fatalf("overriding resource_claims = %+v", rcs)
	}
}
