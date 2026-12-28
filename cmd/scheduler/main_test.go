package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/app"
	"github.com/bismigel/vramsched/internal/config"
)

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	runErr := fn()
	if err := w.Close(); err != nil {
		os.Stdout = old
		t.Fatal(err)
	}
	os.Stdout = old
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	return string(out), runErr
}

func TestVersionOutput(t *testing.T) {
	want := fmt.Sprintf("vramsched %s (%s) %s\n", version, commit, runtime.Version())
	for _, args := range [][]string{{"version"}, {"--version"}, {"-v"}} {
		out, err := captureStdout(t, func() error { return run(args) })
		if err != nil {
			t.Fatalf("run(%v): %v", args, err)
		}
		if out != want {
			t.Errorf("run(%v) output = %q, want %q", args, out, want)
		}
	}
}

func TestServeDemoConfigExclusive(t *testing.T) {
	tests := [][]string{
		{"serve", "--demo", "--config", "x.yaml"},
		{"serve", "--config", "x.yaml", "--demo"},
		{"serve", "--demo", "--config=x.yaml"},
	}
	for _, args := range tests {
		err := run(args)
		if err == nil {
			t.Fatalf("run(%v) succeeded, want exit 2", args)
		}
		var ee *exitError
		if !errors.As(err, &ee) {
			t.Fatalf("run(%v) error = %v, want *exitError", args, err)
		}
		if ee.code != 2 {
			t.Errorf("run(%v) exit code = %d, want 2", args, ee.code)
		}
		if ee.Error() != "--demo and --config are mutually exclusive" {
			t.Errorf("run(%v) message = %q", args, ee.Error())
		}
	}
}

func TestCheckInitOverwrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("original\n"), 0644); err != nil {
		t.Fatal(err)
	}

	err := checkInitOverwrite(path, false)
	var ee *exitError
	if !errors.As(err, &ee) || ee.code != 1 {
		t.Fatalf("checkInitOverwrite(existing, false) = %v, want exitError code 1", err)
	}
	wantMsg := path + " already exists; use --force to overwrite"
	if ee.Error() != wantMsg {
		t.Errorf("message = %q, want %q", ee.Error(), wantMsg)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "original\n" {
		t.Errorf("existing file changed to %q", data)
	}

	if err := checkInitOverwrite(path, true); err != nil {
		t.Errorf("checkInitOverwrite(existing, true) = %v, want nil", err)
	}
	missing := filepath.Join(dir, "new.yaml")
	if err := checkInitOverwrite(missing, false); err != nil {
		t.Errorf("checkInitOverwrite(missing, false) = %v, want nil", err)
	}
	if !strings.HasSuffix(wantMsg, "use --force to overwrite") {
		t.Fatal("unreachable sanity check")
	}
}

type fakeSIGHUPReloader struct {
	mu    sync.Mutex
	calls int
	res   *app.ReloadResult
	err   error
}

func (f *fakeSIGHUPReloader) Reload(ctx context.Context) (*app.ReloadResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.res, f.err
}

func (f *fakeSIGHUPReloader) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeSIGHUPReloader) setResult(res *app.ReloadResult, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.res = res
	f.err = err
}

func TestHandleSIGHUPReloadsInvokesReloadAndNeverExits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := make(chan os.Signal, 2)
	fake := &fakeSIGHUPReloader{res: &app.ReloadResult{
		Reloaded: true, Added: []string{}, Removed: []string{}, Updated: []string{}, Unchanged: 2,
	}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	done := make(chan struct{})
	go func() {
		handleSIGHUPReloads(ctx, ch, fake, logger)
		close(done)
	}()

	ch <- syscall.SIGHUP
	waitCalls := func(want int) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if fake.count() == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("reload calls = %d, want %d", fake.count(), want)
	}
	waitCalls(1)

	// A rejected reload (named conflicts) is logged and the loop continues.
	fake.setResult(nil, &app.ErrReloadConflicts{Conflicts: []config.Conflict{{
		Subject: "alpha", Field: "vram_mb", Reason: "hard change requires Unloaded", State: "Active",
	}}})
	ch <- syscall.SIGHUP
	waitCalls(2)

	select {
	case <-done:
		t.Fatal("handleSIGHUPReloads exited without ctx cancellation")
	default:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleSIGHUPReloads did not exit on ctx cancellation")
	}
}
