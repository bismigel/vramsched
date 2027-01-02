package config

import (
	"strings"
	"testing"
)

const routeTestBase = "server:\n  listen_addr: \":8080\"\nmodels:\n  - name: nitro\n    engine: mock\n  - name: reference\n    engine: mock\n"

func TestParseRoutes(t *testing.T) {
	cfg, err := Parse([]byte(routeTestBase + "routes:\n  route:nitro:\n    target: nitro\n    fallback: auto\n  route:reference:\n    target: reference\n    fallback: route:auto\n  route:auto:\n    candidates: [nitro, reference]\n    policy: first-available\n    wake_on_demand: false\n"))
	if err != nil {
		t.Fatalf("Parse routes: %v", err)
	}
	if len(cfg.Routes) != 3 {
		t.Fatalf("len(routes) = %d, want 3", len(cfg.Routes))
	}
	if !cfg.Routes["route:nitro"].FallbackAuto() || !cfg.Routes["route:reference"].FallbackAuto() {
		t.Fatal("fallback spellings were not recognized")
	}
	if cfg.Routes["route:auto"].WakeOnDemandEnabled() {
		t.Fatal("wake_on_demand false was not preserved")
	}
}

func TestParseRejectsInvalidRoutes(t *testing.T) {
	tests := []struct {
		name    string
		routes  string
		wantErr string
	}{
		{"unknown candidate", "routes:\n  route:auto:\n    candidates: [missing]\n", "unknown model or mode"},
		{"fallback without auto", "routes:\n  route:nitro:\n    target: nitro\n    fallback: auto\n", "requires an auto route"},
		{"route collides with model", "routes:\n  nitro:\n    target: reference\n", "collides with model"},
		{"target and candidates", "routes:\n  route:auto:\n    target: nitro\n    candidates: [reference]\n", "mutually exclusive"},
		{"auto with fallback", "routes:\n  route:auto:\n    candidates: [nitro]\n    fallback: auto\n", "auto routes cannot have a fallback"},
		{"candidate is route", "routes:\n  route:auto:\n    candidates: [route:nitro]\n  route:nitro:\n    target: nitro\n", "candidate"},
		{"invalid policy", "routes:\n  route:auto:\n    candidates: [nitro]\n    policy: random\n", "unsupported policy"},
		{"duplicate candidate", "routes:\n  route:auto:\n    candidates: [nitro, nitro]\n", "duplicate candidate"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(routeTestBase + tc.routes))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestDiffAllowsRouteOnlyChanges(t *testing.T) {
	oldCfg, err := Parse([]byte(routeTestBase + "routes:\n  route:auto:\n    candidates: [nitro, reference]\n"))
	if err != nil {
		t.Fatal(err)
	}
	newCfg, err := Parse([]byte(routeTestBase + "routes:\n  route:auto:\n    candidates: [reference, nitro]\n"))
	if err != nil {
		t.Fatal(err)
	}
	plan, conflicts := Diff(oldCfg, newCfg, nil, nil, nil)
	if len(conflicts) != 0 {
		t.Fatalf("conflicts = %+v", conflicts)
	}
	if plan == nil || plan.Unchanged != 2 {
		t.Fatalf("plan = %+v, want two unchanged models", plan)
	}
}

func TestDiffProtectsRouteReferencedModel(t *testing.T) {
	oldCfg, err := Parse([]byte(routeTestBase + "routes:\n  route:auto:\n    candidates: [nitro, reference]\n"))
	if err != nil {
		t.Fatal(err)
	}
	newCfg := *oldCfg
	newCfg.Models = []ModelConfig{oldCfg.Models[1]}
	live := func(string) (string, int64, int, bool) { return "Unloaded", 0, 0, true }
	_, conflicts := Diff(oldCfg, &newCfg, live, nil, nil)
	found := false
	for _, conflict := range conflicts {
		if conflict.Subject == "nitro" && conflict.Field == "routes" {
			found = true
		}
	}
	if !found {
		t.Fatalf("conflicts = %+v, want route reference conflict for nitro", conflicts)
	}
}

func TestDiffAllowsRouteAndModelRemovalTogether(t *testing.T) {
	oldCfg, err := Parse([]byte(routeTestBase + "routes:\n  route:auto:\n    candidates: [nitro, reference]\n"))
	if err != nil {
		t.Fatal(err)
	}
	newCfg := *oldCfg
	newCfg.Models = []ModelConfig{oldCfg.Models[1]}
	newCfg.Routes = nil
	live := func(string) (string, int64, int, bool) { return "Unloaded", 0, 0, true }
	plan, conflicts := Diff(oldCfg, &newCfg, live, nil, nil)
	if len(conflicts) != 0 {
		t.Fatalf("conflicts = %+v, want combined route/model removal to be allowed", conflicts)
	}
	if plan == nil || len(plan.Removed) != 1 || plan.Removed[0].ID != "nitro" {
		t.Fatalf("plan = %+v, want only nitro removed", plan)
	}
}
