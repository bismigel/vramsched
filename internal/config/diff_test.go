package config

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

const diffBaseYAML = `
server:
  listen_addr: "127.0.0.1:18080"
models:
  - name: alpha
    engine: mock
    vram_mb: 1000
    aliases: [a1]
  - name: beta
    engine: vllm_sleep
    endpoint: http://127.0.0.1:8000
    vram_mb: 2000
  - name: gamma
    engine: mock
    vram_mb: 500
modes:
  m1:
    default: a
    options:
      a: alpha
      b: beta
`

func mustDiffConfig(t *testing.T, yaml string) *Config {
	t.Helper()
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	return cfg
}

func diffBaseConfig(t *testing.T) *Config {
	t.Helper()
	return mustDiffConfig(t, diffBaseYAML)
}

func diffModel(c *Config, id string) *ModelConfig {
	for i := range c.Models {
		if c.Models[i].Name == id {
			return &c.Models[i]
		}
	}
	panic("model not found: " + id)
}

func diffRemoveModel(c *Config, id string) {
	out := c.Models[:0]
	for _, m := range c.Models {
		if m.Name != id {
			out = append(out, m)
		}
	}
	c.Models = out
}

func diffBoolPtr(v bool) *bool { return &v }

type diffLiveInfo struct {
	state    string
	inFlight int64
	queued   int
}

type diffExpChange struct {
	ID   string
	Kind string
}

type diffExpMode struct {
	Name string
	Kind string
}

type diffCase struct {
	name          string
	oldMut        func(*Config)
	newMut        func(*Config)
	live          map[string]diffLiveInfo
	active        map[string]string
	switching     map[string]bool
	wantConflicts []Conflict
	wantAdded     []diffExpChange
	wantRemoved   []diffExpChange
	wantUpdated   []diffExpChange
	wantModes     []diffExpMode
	wantUnchanged *int
}

func intPtr(v int) *int { return &v }

func TestDiffRules(t *testing.T) {
	cases := []diffCase{
		{
			name:   "immutable server change",
			newMut: func(c *Config) { c.Server.MaxJSONBodyMB = 64 },
			wantConflicts: []Conflict{
				{Subject: "server", Reason: "requires restart"},
			},
		},
		{
			name:   "immutable config watch toggle",
			newMut: func(c *Config) { c.Server.ConfigWatch = true },
			wantConflicts: []Conflict{
				{Subject: "server", Reason: "requires restart"},
			},
		},
		{
			name:   "immutable config watch interval change",
			newMut: func(c *Config) { c.Server.ConfigWatchInterval = NewDuration(5 * time.Second) },
			wantConflicts: []Conflict{
				{Subject: "server", Reason: "requires restart"},
			},
		},
		{
			name:   "immutable observability change",
			newMut: func(c *Config) { c.Observability.ServiceName = "other" },
			wantConflicts: []Conflict{
				{Subject: "observability", Reason: "requires restart"},
			},
		},
		{
			name:   "immutable telemetry change",
			newMut: func(c *Config) { c.Telemetry.CacheTTL = NewDuration(500 * time.Millisecond) },
			wantConflicts: []Conflict{
				{Subject: "telemetry", Reason: "requires restart"},
			},
		},
		{
			name:   "immutable scheduler change",
			newMut: func(c *Config) { c.Scheduler.MaxQueueDepth = 9 },
			wantConflicts: []Conflict{
				{Subject: "scheduler", Reason: "requires restart"},
			},
		},
		{
			name:   "immutable cluster change",
			newMut: func(c *Config) { c.Cluster.Enabled = true },
			wantConflicts: []Conflict{
				{Subject: "cluster", Reason: "requires restart"},
			},
		},
		{
			name:   "hard change on active model conflicts",
			newMut: func(c *Config) { diffModel(c, "alpha").VramMB = 1500 },
			live:   map[string]diffLiveInfo{"alpha": {state: "Active"}},
			wantConflicts: []Conflict{
				{Subject: "alpha", Field: "vram_mb", Reason: "hard change requires Unloaded", State: "Active"},
			},
		},
		{
			name:   "hard change with in-flight request conflicts",
			newMut: func(c *Config) { diffModel(c, "alpha").VramMB = 1500 },
			live:   map[string]diffLiveInfo{"alpha": {state: "Unloaded", inFlight: 1}},
			wantConflicts: []Conflict{
				{Subject: "alpha", Field: "vram_mb", Reason: "hard change requires Unloaded", State: "Unloaded"},
			},
		},
		{
			name:   "hard change with queued waiter conflicts",
			newMut: func(c *Config) { diffModel(c, "alpha").VramMB = 1500 },
			live:   map[string]diffLiveInfo{"alpha": {state: "Unloaded", queued: 1}},
			wantConflicts: []Conflict{
				{Subject: "alpha", Field: "vram_mb", Reason: "hard change requires Unloaded", State: "Unloaded"},
			},
		},
		{
			name:          "hard change on unloaded model allowed",
			newMut:        func(c *Config) { diffModel(c, "alpha").VramMB = 1500 },
			wantUpdated:   []diffExpChange{{ID: "alpha", Kind: "hard"}},
			wantUnchanged: intPtr(2),
		},
		{
			name:          "soft change on active model allowed",
			newMut:        func(c *Config) { diffModel(c, "alpha").Aliases = []string{"a2"} },
			live:          map[string]diffLiveInfo{"alpha": {state: "Active"}},
			wantUpdated:   []diffExpChange{{ID: "alpha", Kind: "soft"}},
			wantUnchanged: intPtr(2),
		},
		{
			name:   "removal of model referenced by new modes conflicts",
			newMut: func(c *Config) { diffRemoveModel(c, "alpha") },
			wantConflicts: []Conflict{
				{Subject: "alpha", Field: "modes", Reason: `model is referenced by mode "m1"`},
			},
		},
		{
			name:          "removal of unreferenced unloaded model allowed",
			newMut:        func(c *Config) { diffRemoveModel(c, "gamma") },
			wantRemoved:   []diffExpChange{{ID: "gamma", Kind: "remove"}},
			wantUnchanged: intPtr(2),
		},
		{
			name:   "removal of active model conflicts",
			newMut: func(c *Config) { diffRemoveModel(c, "gamma") },
			live:   map[string]diffLiveInfo{"gamma": {state: "Active"}},
			wantConflicts: []Conflict{
				{Subject: "gamma", Field: "state", Reason: "removal requires Unloaded", State: "Active"},
			},
		},
		{
			name:   "removal of in-flight model conflicts",
			newMut: func(c *Config) { diffRemoveModel(c, "gamma") },
			live:   map[string]diffLiveInfo{"gamma": {state: "Unloaded", inFlight: 1}},
			wantConflicts: []Conflict{
				{Subject: "gamma", Field: "state", Reason: "removal requires Unloaded", State: "Unloaded"},
			},
		},
		{
			name:   "removal of queued model conflicts",
			newMut: func(c *Config) { diffRemoveModel(c, "gamma") },
			live:   map[string]diffLiveInfo{"gamma": {state: "Unloaded", queued: 1}},
			wantConflicts: []Conflict{
				{Subject: "gamma", Field: "state", Reason: "removal requires Unloaded", State: "Unloaded"},
			},
		},
		{
			name: "add model",
			newMut: func(c *Config) {
				c.Models = append(c.Models, ModelConfig{Name: "delta", Engine: EngineMock, VramMB: 250})
			},
			wantAdded:     []diffExpChange{{ID: "delta", Kind: "add"}},
			wantUnchanged: intPtr(3),
		},
		{
			name: "active option removal conflicts",
			newMut: func(c *Config) {
				mc := c.Modes["m1"]
				mc.Options = map[string]string{"b": "beta"}
				mc.Default = "b"
				c.Modes["m1"] = mc
			},
			active: map[string]string{"m1": "a"},
			wantConflicts: []Conflict{
				{Subject: "m1", Field: "active_option", Reason: "active option removed; switch to off first"},
			},
		},
		{
			name: "multiple conflicts collected and sorted",
			newMut: func(c *Config) {
				c.Server.MaxJSONBodyMB = 64
				diffModel(c, "alpha").VramMB = 1500
				diffRemoveModel(c, "beta")
			},
			live: map[string]diffLiveInfo{
				"alpha": {state: "Active"},
				"beta":  {state: "Active"},
			},
			wantConflicts: []Conflict{
				{Subject: "alpha", Field: "vram_mb", Reason: "hard change requires Unloaded", State: "Active"},
				{Subject: "beta", Field: "modes", Reason: `model is referenced by mode "m1"`},
				{Subject: "beta", Field: "state", Reason: "removal requires Unloaded", State: "Active"},
				{Subject: "server", Reason: "requires restart"},
			},
		},
		{
			name:          "identical configs",
			wantUnchanged: intPtr(3),
		},
		{
			name:      "mid-switch mode conflicts",
			switching: map[string]bool{"m1": true},
			wantConflicts: []Conflict{
				{Subject: "m1", Field: "switching", Reason: "mode switch in flight; retry after it completes"},
			},
		},
		{
			name: "off survives option-set changes",
			newMut: func(c *Config) {
				mc := c.Modes["m1"]
				mc.Options = map[string]string{"b": "beta"}
				mc.Default = "b"
				c.Modes["m1"] = mc
			},
			active:        map[string]string{"m1": "off"},
			wantModes:     []diffExpMode{{Name: "m1", Kind: "update"}},
			wantUnchanged: intPtr(3),
		},
		{
			name: "mode removal while off allowed",
			newMut: func(c *Config) {
				delete(c.Modes, "m1")
			},
			active:        map[string]string{"m1": "off"},
			wantModes:     []diffExpMode{{Name: "m1", Kind: "remove"}},
			wantUnchanged: intPtr(3),
		},
		{
			name: "mode removal while active conflicts",
			newMut: func(c *Config) {
				delete(c.Modes, "m1")
			},
			active: map[string]string{"m1": "a"},
			wantConflicts: []Conflict{
				{Subject: "m1", Field: "active_option", Reason: "active option removed; switch to off first"},
			},
		},
		{
			name: "mode update when active option survives",
			newMut: func(c *Config) {
				mc := c.Modes["m1"]
				mc.Options = map[string]string{"a": "alpha", "b": "beta", "c": "gamma"}
				c.Modes["m1"] = mc
			},
			active:        map[string]string{"m1": "a"},
			wantModes:     []diffExpMode{{Name: "m1", Kind: "update"}},
			wantUnchanged: intPtr(3),
		},
		{
			name: "new mode add",
			newMut: func(c *Config) {
				c.Modes["m2"] = ModeConfig{Default: "g", Options: map[string]string{"g": "gamma"}}
			},
			active:        map[string]string{"m1": "off"},
			wantModes:     []diffExpMode{{Name: "m2", Kind: "add"}},
			wantUnchanged: intPtr(3),
		},
		{
			name:          "ReloadOnUnknownSleep treated as hard unloaded allowed",
			newMut:        func(c *Config) { diffModel(c, "beta").ReloadOnUnknownSleep = diffBoolPtr(false) },
			wantUpdated:   []diffExpChange{{ID: "beta", Kind: "hard"}},
			wantUnchanged: intPtr(2),
		},
		{
			name:   "ReloadOnUnknownSleep treated as hard on active model",
			newMut: func(c *Config) { diffModel(c, "beta").ReloadOnUnknownSleep = diffBoolPtr(false) },
			live:   map[string]diffLiveInfo{"beta": {state: "Active"}},
			wantConflicts: []Conflict{
				{Subject: "beta", Field: "reload_on_unknown_sleep", Reason: "hard change requires Unloaded", State: "Active"},
			},
		},
		{
			name: "command order is significant",
			oldMut: func(c *Config) {
				diffModel(c, "alpha").Command = []string{"run", "a"}
			},
			newMut: func(c *Config) {
				diffModel(c, "alpha").Command = []string{"a", "run"}
			},
			live: map[string]diffLiveInfo{"alpha": {state: "Active"}},
			wantConflicts: []Conflict{
				{Subject: "alpha", Field: "command", Reason: "hard change requires Unloaded", State: "Active"},
			},
		},
		{
			name: "env map order insensitive",
			oldMut: func(c *Config) {
				diffModel(c, "alpha").Env = map[string]string{"A": "1", "B": "2"}
			},
			newMut: func(c *Config) {
				diffModel(c, "alpha").Env = map[string]string{"B": "2", "A": "1"}
			},
			wantUnchanged: intPtr(3),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldCfg := diffBaseConfig(t)
			newCfg := diffBaseConfig(t)
			if tc.oldMut != nil {
				tc.oldMut(oldCfg)
			}
			if tc.newMut != nil {
				tc.newMut(newCfg)
			}
			live := func(id string) (string, int64, int, bool) {
				if li, ok := tc.live[id]; ok {
					return li.state, li.inFlight, li.queued, true
				}
				return "Unloaded", 0, 0, true
			}
			active := func(mode string) string {
				if v, ok := tc.active[mode]; ok {
					return v
				}
				return "off"
			}
			switching := func(mode string) bool { return tc.switching[mode] }

			plan, conflicts := Diff(oldCfg, newCfg, live, active, switching)

			if len(tc.wantConflicts) > 0 {
				if plan != nil {
					t.Fatalf("expected nil plan on conflicts, got %#v", plan)
				}
				if !reflect.DeepEqual(conflicts, tc.wantConflicts) {
					t.Fatalf("conflicts mismatch:\n got: %#v\nwant: %#v", conflicts, tc.wantConflicts)
				}
				return
			}
			if conflicts != nil {
				t.Fatalf("unexpected conflicts: %#v", conflicts)
			}
			if plan == nil {
				t.Fatal("expected non-nil plan")
			}
			assertChanges(t, "added", plan.Added, tc.wantAdded, "add")
			assertChanges(t, "removed", plan.Removed, tc.wantRemoved, "remove")
			assertChanges(t, "updated", plan.Updated, tc.wantUpdated, "")
			assertModes(t, plan.Modes, tc.wantModes)
			if tc.wantUnchanged != nil && plan.Unchanged != *tc.wantUnchanged {
				t.Fatalf("Unchanged = %d, want %d", plan.Unchanged, *tc.wantUnchanged)
			}
		})
	}
}

func assertChanges(t *testing.T, label string, got []ModelChange, want []diffExpChange, addKind string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d changes %#v, want %d %#v", label, len(got), got, len(want), want)
	}
	for i := range want {
		if got[i].ID != want[i].ID || (want[i].Kind != "" && got[i].Kind != want[i].Kind) {
			t.Fatalf("%s[%d] = {%s %s}, want %#v", label, i, got[i].ID, got[i].Kind, want[i])
		}
		switch got[i].Kind {
		case "add":
			if got[i].Old != nil || got[i].New == nil {
				t.Fatalf("%s[%d] add must have only New: %#v", label, i, got[i])
			}
		case "remove":
			if got[i].Old == nil || got[i].New != nil {
				t.Fatalf("%s[%d] remove must have only Old: %#v", label, i, got[i])
			}
		case "soft", "hard":
			if got[i].Old == nil || got[i].New == nil {
				t.Fatalf("%s[%d] %s must have Old and New: %#v", label, i, got[i].Kind, got[i])
			}
		}
	}
}

func assertModes(t *testing.T, got []ModeChange, want []diffExpMode) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("modes: got %d changes %#v, want %d %#v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i].Name != want[i].Name || got[i].Kind != want[i].Kind {
			t.Fatalf("modes[%d] = {%s %s}, want %#v", i, got[i].Name, got[i].Kind, want[i])
		}
		switch got[i].Kind {
		case "add":
			if got[i].Old != nil || got[i].New == nil {
				t.Fatalf("modes[%d] add must have only New: %#v", i, got[i])
			}
		case "remove":
			if got[i].Old == nil || got[i].New != nil {
				t.Fatalf("modes[%d] remove must have only Old: %#v", i, got[i])
			}
		case "update":
			if got[i].Old == nil || got[i].New == nil {
				t.Fatalf("modes[%d] update must have Old and New: %#v", i, got[i])
			}
		}
	}
}

func TestDiffSoftFields(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*ModelConfig)
	}{
		{name: "aliases", mut: func(m *ModelConfig) { m.Aliases = []string{"a2"} }},
		{name: "upstream_model", mut: func(m *ModelConfig) { m.UpstreamModel = "upstream-x" }},
		{name: "default_params", mut: func(m *ModelConfig) { m.DefaultParams = map[string]any{"temperature": 0.5} }},
		{name: "idle_ttl", mut: func(m *ModelConfig) { m.IdleTTL = NewDuration(3 * time.Minute) }},
		{name: "sleep_l2_ttl", mut: func(m *ModelConfig) { m.SleepL2TTL = NewDuration(4 * time.Minute) }},
		{
			name: "warmup",
			mut: func(m *ModelConfig) {
				m.Warmup = &WarmupConfig{Path: "/warm", Method: "POST", Timeout: NewDuration(time.Second)}
			},
		},
		{name: "api_key_env", mut: func(m *ModelConfig) { m.APIKeyEnv = "MY_MODEL_KEY" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldCfg := diffBaseConfig(t)
			newCfg := diffBaseConfig(t)
			tc.mut(diffModel(newCfg, "alpha"))
			plan, conflicts := Diff(oldCfg, newCfg,
				func(id string) (string, int64, int, bool) { return "Active", 0, 0, true },
				func(string) string { return "off" },
				func(string) bool { return false })
			if conflicts != nil {
				t.Fatalf("unexpected conflicts: %#v", conflicts)
			}
			if plan == nil || len(plan.Updated) != 1 || plan.Updated[0].ID != "alpha" || plan.Updated[0].Kind != "soft" {
				t.Fatalf("expected one soft update for alpha, got %#v", plan)
			}
		})
	}
}

func TestDiffHardFields(t *testing.T) {
	cases := []struct {
		name  string
		field string
		mut   func(old, new *ModelConfig)
	}{
		{"engine", "engine", func(o, n *ModelConfig) { o.Engine = EngineMock; n.Engine = EngineVLLMSleep }},
		{"endpoint", "endpoint", func(o, n *ModelConfig) { o.Endpoint = "http://old:1"; n.Endpoint = "http://new:1" }},
		{"command", "command", func(o, n *ModelConfig) { o.Command = []string{"a"}; n.Command = []string{"b"} }},
		{"env", "env", func(o, n *ModelConfig) {
			o.Env = map[string]string{"A": "1"}
			n.Env = map[string]string{"A": "2"}
		}},
		{"gpu", "gpu", func(o, n *ModelConfig) { o.GPU = "0"; n.GPU = "1" }},
		{"vram_mb", "vram_mb", func(o, n *ModelConfig) { o.VramMB = 1000; n.VramMB = 1001 }},
		{"host_ram_mb", "host_ram_mb", func(o, n *ModelConfig) { o.HostRAMMB = 1000; n.HostRAMMB = 1001 }},
		{"pinned", "pinned", func(o, n *ModelConfig) { o.Pinned = false; n.Pinned = true }},
		{"node_selector", "node_selector", func(o, n *ModelConfig) {
			o.NodeSelector = map[string]string{"gpu": "a"}
			n.NodeSelector = map[string]string{"gpu": "b"}
		}},
		{"health_path", "health_path", func(o, n *ModelConfig) { o.HealthPath = "/health"; n.HealthPath = "/ready" }},
		{"startup_timeout", "startup_timeout", func(o, n *ModelConfig) {
			o.StartupTimeout = NewDuration(time.Minute)
			n.StartupTimeout = NewDuration(2 * time.Minute)
		}},
		{"shutdown_timeout", "shutdown_timeout", func(o, n *ModelConfig) {
			o.ShutdownTimeout = NewDuration(10 * time.Second)
			n.ShutdownTimeout = NewDuration(20 * time.Second)
		}},
		{"mock", "mock", func(o, n *ModelConfig) {
			o.Mock = MockConfig{WakeDelay: NewDuration(time.Second)}
			n.Mock = MockConfig{WakeDelay: NewDuration(2 * time.Second)}
		}},
		{"k8s_pod", "k8s_pod", func(o, n *ModelConfig) {
			o.K8sPod = &K8sPodConfig{Image: "old-image"}
			n.K8sPod = &K8sPodConfig{Image: "new-image"}
		}},
		{"reload_on_unknown_sleep", "reload_on_unknown_sleep", func(o, n *ModelConfig) {
			o.ReloadOnUnknownSleep = diffBoolPtr(true)
			n.ReloadOnUnknownSleep = diffBoolPtr(false)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldCfg := diffBaseConfig(t)
			newCfg := diffBaseConfig(t)
			tc.mut(diffModel(oldCfg, "alpha"), diffModel(newCfg, "alpha"))
			plan, conflicts := Diff(oldCfg, newCfg,
				func(id string) (string, int64, int, bool) { return "Active", 0, 0, true },
				func(string) string { return "off" },
				func(string) bool { return false })
			if plan != nil {
				t.Fatalf("expected nil plan, got %#v", plan)
			}
			want := []Conflict{{
				Subject: "alpha",
				Field:   tc.field,
				Reason:  "hard change requires Unloaded",
				State:   "Active",
			}}
			if !reflect.DeepEqual(conflicts, want) {
				t.Fatalf("conflicts = %#v, want %#v", conflicts, want)
			}
		})
	}
}

func TestDiffTemplatesIgnored(t *testing.T) {
	base := `
server:
  listen_addr: "127.0.0.1:18080"
templates:
  t:
    engine: mock
    vram_mb: 1000
    aliases: [shared]
models:
  - name: alpha
    template: t
`
	t.Run("unused template edit is unchanged", func(t *testing.T) {
		oldCfg := mustDiffConfig(t, base)
		newCfg := mustDiffConfig(t, `
server:
  listen_addr: "127.0.0.1:18080"
templates:
  t:
    engine: mock
    vram_mb: 1000
    aliases: [shared]
  unused:
    engine: mock
    vram_mb: 9999
models:
  - name: alpha
    template: t
`)
		plan, conflicts := Diff(oldCfg, newCfg,
			func(string) (string, int64, int, bool) { return "Active", 0, 0, true },
			func(string) string { return "off" },
			func(string) bool { return false })
		if conflicts != nil {
			t.Fatalf("unexpected conflicts: %#v", conflicts)
		}
		if plan == nil || plan.Unchanged != 1 || len(plan.Updated) != 0 || len(plan.Added) != 0 || len(plan.Removed) != 0 {
			t.Fatalf("expected unchanged plan, got %#v", plan)
		}
	})

	t.Run("template change that changes resolved model is a normal change", func(t *testing.T) {
		oldCfg := mustDiffConfig(t, base)
		newCfg := mustDiffConfig(t, `
server:
  listen_addr: "127.0.0.1:18080"
templates:
  t:
    engine: mock
    vram_mb: 1000
    aliases: [changed]
models:
  - name: alpha
    template: t
`)
		plan, conflicts := Diff(oldCfg, newCfg,
			func(string) (string, int64, int, bool) { return "Active", 0, 0, true },
			func(string) string { return "off" },
			func(string) bool { return false })
		if conflicts != nil {
			t.Fatalf("unexpected conflicts: %#v", conflicts)
		}
		if plan == nil || len(plan.Updated) != 1 || plan.Updated[0].Kind != "soft" {
			t.Fatalf("expected soft update, got %#v", plan)
		}
	})
}

func TestDiffDurationValueSemantics(t *testing.T) {
	withExplicit := `
server:
  listen_addr: "127.0.0.1:18080"
  shutdown_timeout: 15s
models:
  - name: alpha
    engine: mock
    vram_mb: 1000
    startup_timeout: 2m
    idle_ttl: 5m
    sleep_l2_ttl: 5m
`
	withDefaults := `
server:
  listen_addr: "127.0.0.1:18080"
models:
  - name: alpha
    engine: mock
    vram_mb: 1000
`
	oldCfg := mustDiffConfig(t, withExplicit)
	newCfg := mustDiffConfig(t, withDefaults)
	plan, conflicts := Diff(oldCfg, newCfg,
		func(string) (string, int64, int, bool) { return "Active", 0, 0, true },
		func(string) string { return "off" },
		func(string) bool { return false })
	if conflicts != nil {
		t.Fatalf("unexpected conflicts: %#v", conflicts)
	}
	if plan == nil || plan.Unchanged != 1 || len(plan.Updated) != 0 {
		t.Fatalf("explicit vs default equal duration should be unchanged, got %#v", plan)
	}
}

func TestDiffDeterministic(t *testing.T) {
	makeCfg := func() *Config {
		c := diffBaseConfig(t)
		c.Server.MaxJSONBodyMB = 64
		diffModel(c, "alpha").VramMB = 1500
		c.Modes["z"] = ModeConfig{Default: "g", Options: map[string]string{"g": "gamma"}}
		c.Modes["a"] = ModeConfig{Default: "g", Options: map[string]string{"g": "gamma"}}
		c.Modes["m1"] = ModeConfig{Default: "b", Options: map[string]string{"b": "beta"}}
		return c
	}
	oldCfg := makeCfg()
	newCfg := makeCfg()
	live := func(id string) (string, int64, int, bool) {
		if id == "alpha" {
			return "Active", 0, 0, true
		}
		return "Unloaded", 0, 0, true
	}
	active := func(mode string) string {
		if mode == "m1" || mode == "z" || mode == "a" {
			return "missing"
		}
		return "off"
	}
	switching := func(mode string) bool { return mode == "m1" }

	_, want := Diff(oldCfg, newCfg, live, active, switching)
	if len(want) == 0 {
		t.Fatal("expected conflicts")
	}
	for i := 0; i < 50; i++ {
		plan, got := Diff(oldCfg, newCfg, live, active, switching)
		if plan != nil {
			t.Fatalf("iteration %d: expected nil plan", i)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("iteration %d: order changed:\n got: %#v\nwant: %#v", i, got, want)
		}
	}
}

func TestDiffConfigOrder(t *testing.T) {
	oldYAML := `
server:
  listen_addr: "127.0.0.1:18080"
models:
  - name: m1
    engine: mock
    vram_mb: 100
  - name: m2
    engine: mock
    vram_mb: 100
  - name: m3
    engine: mock
    vram_mb: 100
  - name: m4
    engine: mock
    vram_mb: 100
`
	newYAML := `
server:
  listen_addr: "127.0.0.1:18080"
models:
  - name: n1
    engine: mock
    vram_mb: 100
  - name: m4
    engine: mock
    vram_mb: 200
  - name: n2
    engine: mock
    vram_mb: 100
  - name: m2
    engine: mock
    vram_mb: 200
  - name: n3
    engine: mock
    vram_mb: 100
`
	oldCfg := mustDiffConfig(t, oldYAML)
	newCfg := mustDiffConfig(t, newYAML)
	plan, conflicts := Diff(oldCfg, newCfg,
		func(string) (string, int64, int, bool) { return "Unloaded", 0, 0, true },
		func(string) string { return "off" },
		func(string) bool { return false })
	if conflicts != nil {
		t.Fatalf("unexpected conflicts: %#v", conflicts)
	}
	added := make([]string, len(plan.Added))
	for i, c := range plan.Added {
		added[i] = c.ID
	}
	if !reflect.DeepEqual(added, []string{"n1", "n2", "n3"}) {
		t.Fatalf("added order = %v, want new config order", added)
	}
	removed := make([]string, len(plan.Removed))
	for i, c := range plan.Removed {
		removed[i] = c.ID
	}
	if !reflect.DeepEqual(removed, []string{"m1", "m3"}) {
		t.Fatalf("removed order = %v, want old config order", removed)
	}
	updated := make([]string, len(plan.Updated))
	for i, c := range plan.Updated {
		updated[i] = c.ID
	}
	if !reflect.DeepEqual(updated, []string{"m4", "m2"}) {
		t.Fatalf("updated order = %v, want new config order", updated)
	}
	if plan.Unchanged != 0 {
		t.Fatalf("Unchanged = %d, want 0", plan.Unchanged)
	}
}

func TestDiffConflictJSONShape(t *testing.T) {
	marshaled, err := json.Marshal(Conflict{Subject: "server", Reason: "requires restart"})
	if err != nil {
		t.Fatal(err)
	}
	var section map[string]any
	if err := json.Unmarshal(marshaled, &section); err != nil {
		t.Fatal(err)
	}
	if _, hasField := section["field"]; hasField {
		t.Fatalf("section conflict must omit field: %s", marshaled)
	}
	if _, hasState := section["state"]; hasState {
		t.Fatalf("section conflict must omit state: %s", marshaled)
	}
	if section["subject"] != "server" || section["reason"] != "requires restart" {
		t.Fatalf("unexpected section conflict JSON: %s", marshaled)
	}

	marshaled, err = json.Marshal(Conflict{
		Subject: "alpha",
		Field:   "vram_mb",
		Reason:  "hard change requires Unloaded",
		State:   "Active",
	})
	if err != nil {
		t.Fatal(err)
	}
	var modelConflict map[string]any
	if err := json.Unmarshal(marshaled, &modelConflict); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"subject", "field", "reason", "state"} {
		if _, ok := modelConflict[key]; !ok {
			t.Fatalf("model conflict JSON missing %q: %s", key, marshaled)
		}
	}
}
