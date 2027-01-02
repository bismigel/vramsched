package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/app"
	"github.com/bismigel/vramsched/internal/config"
)

type configWatchLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *configWatchLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *configWatchLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newConfigWatchTestLogger() (*slog.Logger, *configWatchLogBuffer) {
	buf := &configWatchLogBuffer{}
	return slog.New(slog.NewTextHandler(buf, nil)), buf
}

type configWatchFakeReloader struct {
	mu         sync.Mutex
	path       string
	calls      int
	contents   []string
	applied    []string
	errForCall func(int) error
}

func (f *configWatchFakeReloader) Reload(context.Context) (*app.ReloadResult, error) {
	data, readErr := os.ReadFile(f.path)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.contents = append(f.contents, string(data))
	if readErr != nil {
		return nil, readErr
	}
	if f.errForCall != nil {
		if err := f.errForCall(f.calls); err != nil {
			return nil, err
		}
	}
	f.applied = append(f.applied, string(data))
	return &app.ReloadResult{Reloaded: true}, nil
}

func (f *configWatchFakeReloader) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *configWatchFakeReloader) snapshot() (int, []string, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, append([]string(nil), f.contents...), append([]string(nil), f.applied...)
}

func startConfigWatchTest(
	t *testing.T,
	path string,
	r reloader,
	logger *slog.Logger,
	pollInterval, debounceStep, debounceMax time.Duration,
	changeDetected func(),
) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	ready := make(chan struct{})
	go func() {
		defer close(done)
		watchConfigWithHooks(ctx, path, r, logger, pollInterval, debounceStep, debounceMax, changeDetected, ready)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("config watcher did not exit during cleanup")
		}
	})
	select {
	case <-ready:
	case <-done:
		t.Fatal("config watcher exited during startup")
	case <-time.After(2 * time.Second):
		t.Fatal("config watcher did not establish its initial hash")
	}
	return cancel, done
}

func waitConfigWatchSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for config change detection")
	}
}

func waitConfigWatchDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("config watcher did not exit")
	}
}

func waitConfigWatchCalls(t *testing.T, fake *configWatchFakeReloader, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if fake.count() == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("reload calls = %d, want %d", fake.count(), want)
}

func waitConfigWatchLog(t *testing.T, buf *configWatchLogBuffer, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), want) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("log does not contain %q: %s", want, buf.String())
}

func writeConfigWatchFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestConfigWatchEnabled(t *testing.T) {
	tests := []struct {
		name string
		cfg  *config.Config
		path string
		want bool
	}{
		{
			name: "empty path",
			cfg:  &config.Config{Server: config.ServerConfig{ConfigWatch: true}},
			path: "",
			want: false,
		},
		{
			name: "demo",
			cfg:  &config.Config{Demo: true, Server: config.ServerConfig{ConfigWatch: true}},
			path: "config.yaml",
			want: false,
		},
		{
			name: "config watch disabled",
			cfg:  &config.Config{},
			path: "config.yaml",
			want: false,
		},
		{
			name: "all set",
			cfg:  &config.Config{Server: config.ServerConfig{ConfigWatch: true}},
			path: "config.yaml",
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := configWatchEnabled(tt.cfg, tt.path); got != tt.want {
				t.Fatalf("configWatchEnabled() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestConfigWatchInitialHashDoesNotReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	_, _ = startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, nil)
	time.Sleep(100 * time.Millisecond)
	if got := fake.count(); got != 0 {
		t.Fatalf("reload calls after startup = %d, want 0", got)
	}
}

func TestConfigWatchContentChangeReloadsOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	detected := make(chan struct{}, 1)
	_, _ = startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, func() {
		select {
		case detected <- struct{}{}:
		default:
		}
	})
	writeConfigWatchFile(t, path, "changed")
	waitConfigWatchSignal(t, detected)
	waitConfigWatchCalls(t, fake, 1)
	_, contents, _ := fake.snapshot()
	if len(contents) != 1 || contents[0] != "changed" {
		t.Fatalf("reloaded contents = %q, want changed", contents)
	}
	time.Sleep(120 * time.Millisecond)
	if got := fake.count(); got != 1 {
		t.Fatalf("reload calls after debounce = %d, want 1", got)
	}
}

func TestConfigWatchRapidWritesReloadLatestOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	detected := make(chan struct{}, 1)
	_, _ = startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 100*time.Millisecond, 400*time.Millisecond, func() {
		select {
		case detected <- struct{}{}:
		default:
		}
	})
	writeConfigWatchFile(t, path, "first")
	waitConfigWatchSignal(t, detected)
	writeConfigWatchFile(t, path, "latest")
	waitConfigWatchCalls(t, fake, 1)
	_, contents, _ := fake.snapshot()
	if len(contents) != 1 || contents[0] != "latest" {
		t.Fatalf("reloaded contents = %q, want latest", contents)
	}
	time.Sleep(150 * time.Millisecond)
	if got := fake.count(); got != 1 {
		t.Fatalf("reload calls for rapid writes = %d, want 1", got)
	}
}

func TestConfigWatchTouchOnlyDoesNotReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "same bytes")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	_, _ = startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, nil)
	now := time.Now()
	if err := os.Chtimes(path, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(120 * time.Millisecond)
	if got := fake.count(); got != 0 {
		t.Fatalf("reload calls after touch = %d, want 0", got)
	}
}

func TestConfigWatchConflictLogsAndRetriesOnNextChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	fake.errForCall = func(call int) error {
		if call == 1 {
			return &app.ErrReloadConflicts{Conflicts: []config.Conflict{{Subject: "server", Reason: "requires restart"}}}
		}
		return nil
	}
	logger, buf := newConfigWatchTestLogger()
	_, done := startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, nil)
	writeConfigWatchFile(t, path, "first")
	waitConfigWatchCalls(t, fake, 1)
	waitConfigWatchLog(t, buf, "config reload rejected")
	waitConfigWatchLog(t, buf, "server")
	_, _, applied := fake.snapshot()
	if len(applied) != 0 {
		t.Fatalf("conflicting reload was applied: %q", applied)
	}
	writeConfigWatchFile(t, path, "second")
	waitConfigWatchCalls(t, fake, 2)
	_, contents, applied := fake.snapshot()
	if len(contents) != 2 || contents[1] != "second" || len(applied) != 1 || applied[0] != "second" {
		t.Fatalf("retry contents = %q, applied = %q", contents, applied)
	}
	select {
	case <-done:
		t.Fatal("watcher exited after reload conflict")
	default:
	}
}

func TestConfigWatchGenericErrorKeepsWatching(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	fake.errForCall = func(call int) error {
		if call == 1 {
			return errors.New("temporary reload failure")
		}
		return nil
	}
	logger, buf := newConfigWatchTestLogger()
	_, done := startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, nil)
	writeConfigWatchFile(t, path, "first")
	waitConfigWatchCalls(t, fake, 1)
	waitConfigWatchLog(t, buf, "temporary reload failure")
	_, _, applied := fake.snapshot()
	if len(applied) != 0 {
		t.Fatalf("failed reload was applied: %q", applied)
	}
	writeConfigWatchFile(t, path, "second")
	waitConfigWatchCalls(t, fake, 2)
	_, _, applied = fake.snapshot()
	if len(applied) != 1 || applied[0] != "second" {
		t.Fatalf("applied after retry = %q, want second", applied)
	}
	select {
	case <-done:
		t.Fatal("watcher exited after generic reload error")
	default:
	}
}

func TestConfigWatchReadErrorIsEdgeTriggeredAndRecoveryReloads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, buf := newConfigWatchTestLogger()
	_, _ = startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, nil)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	waitConfigWatchLog(t, buf, "config watch read failed")
	time.Sleep(80 * time.Millisecond)
	if got := fake.count(); got != 0 {
		t.Fatalf("reload calls while unreadable = %d, want 0", got)
	}
	if got := strings.Count(buf.String(), "config watch read failed"); got != 1 {
		t.Fatalf("read error warnings = %d, want 1; log: %s", got, buf.String())
	}
	writeConfigWatchFile(t, path, "restored")
	waitConfigWatchCalls(t, fake, 1)
	_, contents, _ := fake.snapshot()
	if len(contents) != 1 || contents[0] != "restored" {
		t.Fatalf("reloaded contents after recovery = %q, want restored", contents)
	}
}

func TestConfigWatchDebounceTimerNotPollTick(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	detected := make(chan struct{}, 1)
	// Production ratio: pollInterval > debounceStep.
	pollInterval := 200 * time.Millisecond
	debounceStep := 50 * time.Millisecond
	_, _ = startConfigWatchTest(t, path, fake, logger, pollInterval, debounceStep, time.Second, func() {
		select {
		case detected <- struct{}{}:
		default:
		}
	})
	writeConfigWatchFile(t, path, "v1")
	waitConfigWatchSignal(t, detected)
	detectedAt := time.Now()
	// A second write inside the debounce window moves the trailing edge.
	writeConfigWatchFile(t, path, "v2")
	lastWriteAt := time.Now()
	waitConfigWatchCalls(t, fake, 1)
	reloadedAt := time.Now()
	if d := reloadedAt.Sub(detectedAt); d >= pollInterval {
		t.Fatalf("reload fired %s after detection, want < pollInterval %s: debounce must run on its timer, not the next poll tick", d, pollInterval)
	}
	if d := reloadedAt.Sub(lastWriteAt); d < debounceStep {
		t.Fatalf("reload fired %s after the last write, want >= debounceStep %s of quiet", d, debounceStep)
	}
	_, contents, _ := fake.snapshot()
	if len(contents) != 1 || contents[0] != "v2" {
		t.Fatalf("reloaded contents = %q, want v2", contents)
	}
	time.Sleep(2 * pollInterval)
	if got := fake.count(); got != 1 {
		t.Fatalf("reload calls = %d, want 1", got)
	}
}

func TestConfigWatchDebounceMaxCapsContinuousWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	detected := make(chan struct{}, 1)
	pollInterval := 10 * time.Millisecond
	debounceStep := 50 * time.Millisecond
	debounceMax := 150 * time.Millisecond
	cancel, done := startConfigWatchTest(t, path, fake, logger, pollInterval, debounceStep, debounceMax, func() {
		select {
		case detected <- struct{}{}:
		default:
		}
	})
	// Continuous writes with unique content every ~5ms, lasting longer
	// than debounceMax, so only the debounceMax cap can fire the reload.
	stopWrites := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopWrites:
				return
			default:
			}
			if err := os.WriteFile(path, []byte(fmt.Sprintf("write-%d", i)), 0o600); err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	waitConfigWatchSignal(t, detected)
	firstChangeAt := time.Now()
	waitConfigWatchCalls(t, fake, 1)
	reloadedAt := time.Now()
	// Cancel before the next poll tick plus debounceStep can elapse so no
	// second reload can fire for the writes that follow the cap.
	cancel()
	close(stopWrites)
	wg.Wait()
	waitConfigWatchDone(t, done)
	if got := fake.count(); got != 1 {
		t.Fatalf("reload calls = %d, want exactly 1 under continuous writes (debounceMax cap)", got)
	}
	if d := reloadedAt.Sub(firstChangeAt); d > debounceMax+debounceStep+pollInterval {
		t.Fatalf("reload fired %s after the first change, want no later than roughly debounceMax %s (+ step %s + poll %s)", d, debounceMax, debounceStep, pollInterval)
	}
}

func TestConfigWatchCancelDuringDebounce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	fake := &configWatchFakeReloader{path: path}
	logger, _ := newConfigWatchTestLogger()
	detected := make(chan struct{}, 1)
	cancel, done := startConfigWatchTest(t, path, fake, logger, 10*time.Millisecond, 200*time.Millisecond, 400*time.Millisecond, func() {
		select {
		case detected <- struct{}{}:
		default:
		}
	})
	writeConfigWatchFile(t, path, "changed")
	waitConfigWatchSignal(t, detected)
	cancel()
	waitConfigWatchDone(t, done)
	if got := fake.count(); got != 0 {
		t.Fatalf("reload calls after cancellation = %d, want 0", got)
	}
}

type configWatchPanicReloader struct{}

func (configWatchPanicReloader) Reload(context.Context) (*app.ReloadResult, error) {
	panic("reload panic")
}

func TestConfigWatchRecoversPanic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	writeConfigWatchFile(t, path, "initial")
	logger, buf := newConfigWatchTestLogger()
	_, done := startConfigWatchTest(t, path, configWatchPanicReloader{}, logger, 10*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, nil)
	writeConfigWatchFile(t, path, "changed")
	waitConfigWatchDone(t, done)
	waitConfigWatchLog(t, buf, "config watcher panic")
}
