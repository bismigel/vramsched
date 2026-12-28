package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/bismigel/vramsched/internal/config"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func buildReloadTestApp(t *testing.T, yamlText string) (*App, string) {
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
	application, err := Build(context.Background(), cfg, testLogger(), nil)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := application.Close(ctx); err != nil {
			t.Logf("close app: %v", err)
		}
	})
	return application, path
}

func writeTestConfig(t *testing.T, path, yamlText string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(yamlText), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

const baseReloadYAML = `server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
    idle_ttl: 1m
  - name: gamma
    engine: mock
`

func TestReloadTypedErrors(t *testing.T) {
	app, path := buildReloadTestApp(t, baseReloadYAML)
	ctx := context.Background()

	if _, err := app.Reload(ctx); !errors.Is(err, ErrReloadUnavailable) {
		t.Fatalf("unset source error = %v, want ErrReloadUnavailable", err)
	}

	app.SetReloadSource(path, true)
	if _, err := app.Reload(ctx); !errors.Is(err, ErrDemoConfig) {
		t.Fatalf("demo error = %v, want ErrDemoConfig", err)
	}

	app.SetReloadSource(filepath.Join(t.TempDir(), "missing.yaml"), false)
	var invalid *ErrReloadInvalidConfig
	if _, err := app.Reload(ctx); !errors.As(err, &invalid) {
		t.Fatalf("missing file error = %v, want ErrReloadInvalidConfig", err)
	}

	badPath := filepath.Join(t.TempDir(), "bad.yaml")
	writeTestConfig(t, badPath, "server:\n  listen_addr: ':8080'\nmodels:\n  - name: m\n    engine: mock\n    unknown_field: 1\n")
	app.SetReloadSource(badPath, false)
	if _, err := app.Reload(ctx); !errors.As(err, &invalid) {
		t.Fatalf("invalid yaml error = %v, want ErrReloadInvalidConfig", err)
	}

	conflictPath := filepath.Join(t.TempDir(), "conflict.yaml")
	writeTestConfig(t, conflictPath, `server:
  listen_addr: ":9090"
models:
  - name: alpha
    engine: mock
    idle_ttl: 1m
  - name: gamma
    engine: mock
`)
	app.SetReloadSource(conflictPath, false)
	var conflicts *ErrReloadConflicts
	if _, err := app.Reload(ctx); !errors.As(err, &conflicts) {
		t.Fatalf("immutable change error = %v, want ErrReloadConflicts", err)
	}
	if len(conflicts.Conflicts) == 0 || conflicts.Conflicts[0].Subject != "server" {
		t.Fatalf("conflicts = %+v, want server conflict", conflicts.Conflicts)
	}
}

func TestReloadAppliesPlanAndHook(t *testing.T) {
	app, path := buildReloadTestApp(t, baseReloadYAML)
	app.SetReloadSource(path, false)
	var hookCalls int
	var gotCfg *config.Config
	var gotPlan *config.Plan
	app.SetReloadHook(func(newCfg *config.Config, plan *config.Plan) error {
		hookCalls++
		gotCfg = newCfg
		gotPlan = plan
		return nil
	})

	writeTestConfig(t, path, `server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
    idle_ttl: 2m
  - name: beta
    engine: mock
`)
	res, err := app.Reload(context.Background())
	if err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if !res.Reloaded {
		t.Fatal("Reloaded = false, want true")
	}
	if res.Added == nil || res.Removed == nil || res.Updated == nil {
		t.Fatal("summary slices must be non-nil")
	}
	if len(res.Added) != 1 || res.Added[0] != "beta" {
		t.Fatalf("Added = %v, want [beta]", res.Added)
	}
	if len(res.Removed) != 1 || res.Removed[0] != "gamma" {
		t.Fatalf("Removed = %v, want [gamma]", res.Removed)
	}
	if len(res.Updated) != 1 || res.Updated[0] != "alpha" {
		t.Fatalf("Updated = %v, want [alpha]", res.Updated)
	}
	if res.Unchanged != 0 {
		t.Fatalf("Unchanged = %d, want 0", res.Unchanged)
	}
	if hookCalls != 1 || gotCfg == nil || gotPlan == nil {
		t.Fatalf("hook calls = %d cfg=%v plan=%v", hookCalls, gotCfg, gotPlan)
	}
	if !app.Manager.HasModel("alpha") || !app.Manager.HasModel("beta") || app.Manager.HasModel("gamma") {
		t.Fatalf("manager models = %v", app.Manager.ModelIDs())
	}
	if len(app.CurrentConfig().Models) != 2 {
		t.Fatalf("CurrentConfig models = %d, want 2", len(app.CurrentConfig().Models))
	}
	if app.Config == nil || len(app.Config.Models) != 2 {
		t.Fatal("App.Config was not updated")
	}

	// A second reload with no changes reports every model unchanged.
	res, err = app.Reload(context.Background())
	if err != nil {
		t.Fatalf("second Reload: %v", err)
	}
	if res.Unchanged != 2 || len(res.Added) != 0 || len(res.Updated) != 0 || len(res.Removed) != 0 {
		t.Fatalf("unchanged reload result = %+v", res)
	}
}

func TestReloadInProgressTryLock(t *testing.T) {
	app, path := buildReloadTestApp(t, baseReloadYAML)
	app.SetReloadSource(path, false)
	entered := make(chan struct{})
	release := make(chan struct{})
	app.SetReloadHook(func(*config.Config, *config.Plan) error {
		close(entered)
		<-release
		return nil
	})

	done := make(chan error, 1)
	go func() {
		_, err := app.Reload(context.Background())
		done <- err
	}()
	<-entered
	if _, err := app.Reload(context.Background()); !errors.Is(err, ErrReloadInProgress) {
		t.Fatalf("concurrent Reload error = %v, want ErrReloadInProgress", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first Reload: %v", err)
	}
}

func TestReloadDriverBuildFailureMutatesNothing(t *testing.T) {
	app, path := buildReloadTestApp(t, baseReloadYAML)
	app.SetReloadSource(path, false)
	writeTestConfig(t, path, `server:
  listen_addr: ":8080"
models:
  - name: alpha
    engine: mock
    idle_ttl: 1m
  - name: gamma
    engine: mock
  - name: good
    engine: mock
  - name: bad
    engine: k8s_pod
    k8s_pod:
      image: example.invalid/test:latest
      kubeconfig: /nonexistent/t20-kubeconfig
`)
	_, err := app.Reload(context.Background())
	var drvErr *ErrReloadDriver
	if !errors.As(err, &drvErr) {
		t.Fatalf("Reload error = %v, want ErrReloadDriver", err)
	}
	if drvErr.Model != "bad" {
		t.Fatalf("driver error model = %q, want bad", drvErr.Model)
	}
	if app.Manager.HasModel("good") || app.Manager.HasModel("bad") {
		t.Fatalf("manager mutated on pre-build failure: %v", app.Manager.ModelIDs())
	}
	if len(app.CurrentConfig().Models) != 2 {
		t.Fatal("config replaced on pre-build failure")
	}
}

func TestReloadModeStateInjectionAndHookError(t *testing.T) {
	initialYAML := `server:
  listen_addr: ":8080"
models:
  - name: oslo
    engine: mock
  - name: tokyo
    engine: mock
modes:
  city:
    default: oslo
    options:
      oslo: oslo
      tokyo: tokyo
`
	app, path := buildReloadTestApp(t, initialYAML)
	app.SetReloadSource(path, false)
	app.SetModeState(fakeModeState{active: map[string]string{"city": "oslo"}})

	// Removing the currently active option must be rejected via injected mode state.
	writeTestConfig(t, path, `server:
  listen_addr: ":8080"
models:
  - name: oslo
    engine: mock
  - name: tokyo
    engine: mock
modes:
  city:
    default: tokyo
    options:
      tokyo: tokyo
`)
	var conflicts *ErrReloadConflicts
	if _, err := app.Reload(context.Background()); !errors.As(err, &conflicts) {
		t.Fatalf("active option removal error = %v, want ErrReloadConflicts", err)
	}
	if len(conflicts.Conflicts) == 0 || conflicts.Conflicts[0].Subject != "city" {
		t.Fatalf("conflicts = %+v, want city conflict", conflicts.Conflicts)
	}

	// Hook errors are surfaced as typed conflicts after manager apply.
	writeTestConfig(t, path, initialYAML)
	app.SetModeState(nil)
	app.SetReloadHook(func(*config.Config, *config.Plan) error {
		return errors.New("defensive race")
	})
	if _, err := app.Reload(context.Background()); !errors.As(err, &conflicts) {
		t.Fatalf("hook error = %v, want ErrReloadConflicts", err)
	}
}

func TestReloadConcurrentWithManagerReads(t *testing.T) {
	app, path := buildReloadTestApp(t, baseReloadYAML)
	app.SetReloadSource(path, false)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			_ = app.Manager.ModelIDs()
			_ = app.CurrentConfig()
		}
	}()
	for i := 0; i < 20; i++ {
		writeTestConfig(t, path, baseReloadYAML)
		if _, err := app.Reload(context.Background()); err != nil {
			t.Fatalf("Reload: %v", err)
		}
	}
	wg.Wait()
}

type fakeModeState struct {
	active    map[string]string
	switching map[string]bool
}

func (f fakeModeState) ActiveOption(mode string) string {
	return f.active[mode]
}

func (f fakeModeState) Switching(mode string) bool {
	return f.switching[mode]
}
