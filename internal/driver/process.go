package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const maxLogLineBytes = 8 * 1024

// NewSlogLineWriter returns an io.Writer that splits subprocess output into
// lines and emits each line with a structured logger. It is safe for concurrent
// writes and truncates individual lines at 8 KiB.
func NewSlogLineWriter(logger *slog.Logger, modelID string) io.Writer {
	if logger == nil {
		logger = slog.Default()
	}
	return &slogLineWriter{logger: logger, modelID: modelID}
}

type slogLineWriter struct {
	logger  *slog.Logger
	modelID string
	mu      sync.Mutex
	buf     []byte
}

func (w *slogLineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		idx := bytes.IndexByte(w.buf, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimRight(string(w.buf[:idx]), "\r")
		w.emit(line)
		w.buf = append(w.buf[:0], w.buf[idx+1:]...)
	}
	if len(w.buf) > maxLogLineBytes {
		w.emit(string(w.buf[:maxLogLineBytes]))
		w.buf = append(w.buf[:0], w.buf[maxLogLineBytes:]...)
	}
	return len(p), nil
}

func (w *slogLineWriter) emit(line string) {
	if line == "" {
		return
	}
	if len(line) > maxLogLineBytes {
		line = line[:maxLogLineBytes]
	}
	w.logger.Info("engine output", "model", w.modelID, "line", line)
}

// ProcessOptions configures a local engine subprocess driver.
type ProcessOptions struct {
	ID                string
	Command           []string
	Env               map[string]string
	VRAMRequiredMB    int64
	HostRAMRequiredMB int64
	StartupTimeout    time.Duration
	ShutdownTimeout   time.Duration
	HealthPath        string
	HealthInterval    time.Duration
	LogWriter         io.Writer
	// OnExit is called asynchronously when the child process exits unexpectedly
	// while the driver is Active (not on intentional Release/Close).
	OnExit func(err error)
}

// ProcessDriver spawns and supervises a local inference engine process
// (llama.cpp, Radiance, Strata, Basalt, ...) with ${PORT} injection, health
// polling, and SIGTERM -> SIGKILL shutdown.
type ProcessDriver struct {
	id                string
	command           []string
	env               map[string]string
	vramRequiredMB    int64
	hostRAMRequiredMB int64
	startupTimeout    time.Duration
	shutdownTimeout   time.Duration
	healthPath        string
	healthInterval    time.Duration
	logWriter         io.Writer
	onExit            func(err error)
	client            *http.Client

	opMu    chan struct{}
	stateMu sync.RWMutex
	state   State

	// Owned while opMu is held.
	cmd      *exec.Cmd
	done     chan struct{}
	waitErr  error
	port     int
	endpoint string
}

var _ EngineDriver = (*ProcessDriver)(nil)

// NewProcessDriver validates options and returns a process driver.
func NewProcessDriver(opts ProcessOptions) (*ProcessDriver, error) {
	if strings.TrimSpace(opts.ID) == "" {
		return nil, errors.New("process driver: id is required")
	}
	if len(opts.Command) == 0 || strings.TrimSpace(opts.Command[0]) == "" {
		return nil, errors.New("process driver: command is required")
	}
	if opts.VRAMRequiredMB < 0 || opts.HostRAMRequiredMB < 0 {
		return nil, errors.New("process driver: memory requirements must be >= 0")
	}
	if opts.StartupTimeout <= 0 {
		opts.StartupTimeout = 2 * time.Minute
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 10 * time.Second
	}
	if opts.HealthPath == "" {
		opts.HealthPath = "/health"
	}
	if !strings.HasPrefix(opts.HealthPath, "/") {
		return nil, errors.New("process driver: health path must start with /")
	}
	if opts.HealthInterval <= 0 {
		opts.HealthInterval = 100 * time.Millisecond
	}
	if opts.LogWriter == nil {
		opts.LogWriter = io.Discard
	}
	return &ProcessDriver{
		id:                opts.ID,
		command:           append([]string(nil), opts.Command...),
		env:               cloneStringMap(opts.Env),
		vramRequiredMB:    opts.VRAMRequiredMB,
		hostRAMRequiredMB: opts.HostRAMRequiredMB,
		startupTimeout:    opts.StartupTimeout,
		shutdownTimeout:   opts.ShutdownTimeout,
		healthPath:        opts.HealthPath,
		healthInterval:    opts.HealthInterval,
		logWriter:         opts.LogWriter,
		onExit:            opts.OnExit,
		client:            &http.Client{Timeout: 2 * time.Second},
		opMu:              make(chan struct{}, 1),
		state:             StateUnloaded,
	}, nil
}

func (d *ProcessDriver) ID() string { return d.id }

func (d *ProcessDriver) VRAMRequiredMB() int64    { return d.vramRequiredMB }
func (d *ProcessDriver) HostRAMRequiredMB() int64 { return d.hostRAMRequiredMB }
func (d *ProcessDriver) IsPinned() bool           { return false }

// SupportsState reports only Unloaded: process-backed engines are stopped rather
// than put into GPU sleep.
func (d *ProcessDriver) SupportsState(target State) bool { return target == StateUnloaded }

func (d *ProcessDriver) getState() State {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.state
}

func (d *ProcessDriver) setState(s State) {
	d.stateMu.Lock()
	d.state = s
	d.stateMu.Unlock()
}

func (d *ProcessDriver) State(ctx context.Context) (State, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	default:
		return d.getState(), nil
	}
}

func (d *ProcessDriver) Endpoint() string {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.endpoint
}

func (d *ProcessDriver) lockOp(ctx context.Context) error {
	select {
	case d.opMu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *ProcessDriver) unlockOp() { <-d.opMu }

// Acquire spawns the process, replaces ${PORT} in args/env, polls the health
// endpoint until 200 OK, and returns the loopback base URL.
func (d *ProcessDriver) Acquire(ctx context.Context) (string, error) {
	if err := d.lockOp(ctx); err != nil {
		return "", err
	}
	defer d.unlockOp()

	switch d.getState() {
	case StateActive:
		d.stateMu.RLock()
		ep := d.endpoint
		done := d.done
		d.stateMu.RUnlock()
		if done != nil {
			select {
			case <-done:
				// Child exited before we observed the crash notification;
				// reset and restart cleanly.
				d.stateMu.Lock()
				if d.state == StateActive {
					d.state = StateUnloaded
					d.endpoint = ""
					d.port = 0
				}
				d.stateMu.Unlock()
			default:
				return ep, nil
			}
		} else {
			return ep, nil
		}
	case StateUnloaded:
		// proceed
	default:
		return "", invalidTransition("acquire", d.getState(), StateActive)
	}

	port, err := freePort()
	if err != nil {
		return "", fmt.Errorf("process driver %s: allocate port: %w", d.id, err)
	}
	endpoint := "http://127.0.0.1:" + strconv.Itoa(port)

	d.setState(StateStarting)
	d.stateMu.Lock()
	d.port = port
	d.endpoint = endpoint
	d.stateMu.Unlock()

	if err := d.startProcessLocked(port); err != nil {
		d.setState(StateUnloaded)
		return "", err
	}

	startupCtx, cancel := context.WithTimeout(ctx, d.startupTimeout)
	defer cancel()

	healthErr := d.waitHealthy(startupCtx, endpoint)
	if healthErr != nil {
		// Process failed to become healthy: clean it up and fail the acquire.
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), d.shutdownTimeout+2*time.Second)
		stopErr := d.stopProcessLocked(cleanupCtx)
		cleanupCancel()
		d.setState(StateUnloaded)
		if stopErr != nil {
			return "", fmt.Errorf("process driver %s: health check failed: %v (cleanup: %w)", d.id, healthErr, stopErr)
		}
		return "", fmt.Errorf("process driver %s: health check failed: %w", d.id, healthErr)
	}

	d.setState(StateActive)
	// Close the small race where the child dies immediately after /health
	// returned 200 but before we marked the driver Active.
	d.stateMu.RLock()
	done := d.done
	d.stateMu.RUnlock()
	if done != nil {
		select {
		case <-done:
			d.stateMu.Lock()
			if d.state == StateActive {
				d.state = StateUnloaded
				d.endpoint = ""
				d.port = 0
			}
			d.stateMu.Unlock()
			return "", fmt.Errorf("process driver %s: exited immediately after startup: %v", d.id, d.waitErr)
		default:
		}
	}
	return endpoint, nil
}

func (d *ProcessDriver) startProcessLocked(port int) error {
	portStr := strconv.Itoa(port)
	args := make([]string, len(d.command))
	for i, a := range d.command {
		args[i] = strings.ReplaceAll(a, "${PORT}", portStr)
	}

	envMap := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	for k, v := range d.env {
		envMap[k] = strings.ReplaceAll(v, "${PORT}", portStr)
	}
	envKeys := make([]string, 0, len(envMap))
	for k := range envMap {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)
	env := make([]string, 0, len(envKeys))
	for _, k := range envKeys {
		env = append(env, k+"="+envMap[k])
	}

	cmd := exec.Command(args[0], args[1:]...)
	cmd.Env = env
	cmd.Stdout = d.logWriter
	cmd.Stderr = d.logWriter
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("process driver %s: start %q: %w", d.id, args[0], err)
	}

	done := make(chan struct{})
	d.stateMu.Lock()
	d.cmd = cmd
	d.done = done
	d.waitErr = nil
	d.stateMu.Unlock()
	// waitErr is written before done is closed, which establishes happens-before
	// for any goroutine that observes the close.
	go func() {
		err := cmd.Wait()
		d.waitErr = err
		close(done)
		d.stateMu.Lock()
		unexpected := d.state == StateActive
		onExit := d.onExit
		if unexpected {
			d.state = StateUnloaded
			d.endpoint = ""
			d.port = 0
		}
		d.stateMu.Unlock()
		if unexpected && onExit != nil {
			go onExit(err)
		}
	}()
	return nil
}

func (d *ProcessDriver) waitHealthy(ctx context.Context, endpoint string) error {
	url := strings.TrimRight(endpoint, "/") + d.healthPath
	probe := func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false
		}
		resp, err := d.client.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}

	if probe() {
		return nil
	}
	ticker := time.NewTicker(d.healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.done:
			if d.waitErr != nil {
				return fmt.Errorf("process exited before becoming healthy: %w", d.waitErr)
			}
			return errors.New("process exited before becoming healthy")
		case <-ticker.C:
			if probe() {
				return nil
			}
		}
	}
}

// Release stops the process: Active/Starting -> Stopping -> SIGTERM, then
// SIGKILL after ShutdownTimeout, then Unloaded.
func (d *ProcessDriver) Release(ctx context.Context, target State) error {
	if err := d.lockOp(ctx); err != nil {
		return err
	}
	defer d.unlockOp()

	if target != StateUnloaded {
		return fmt.Errorf("%w: process driver %s only supports Unloaded, got %s", ErrUnsupportedTarget, d.id, target)
	}

	from := d.getState()
	if from == StateUnloaded {
		return nil
	}
	d.setState(StateStopping)
	stopErr := d.stopProcessLocked(ctx)
	d.setState(StateUnloaded)
	return stopErr
}

func (d *ProcessDriver) stopProcessLocked(ctx context.Context) error {
	cmd := d.cmd
	done := d.done
	if cmd == nil || cmd.Process == nil {
		return nil
	}

	select {
	case <-done:
		// Already exited.
		d.cmd = nil
		d.done = nil
		return nil
	default:
	}

	// Mark this as an intentional stop before signalling so the waiter
	// goroutine does not invoke OnExit for a planned shutdown.
	d.stateMu.Lock()
	d.state = StateStopping
	d.stateMu.Unlock()

	_ = signalProcess(cmd, syscall.SIGTERM)

	timer := time.NewTimer(d.shutdownTimeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		_ = signalProcess(cmd, syscall.SIGKILL)
		<-done
	case <-ctx.Done():
		_ = signalProcess(cmd, syscall.SIGKILL)
		<-done
		d.cmd = nil
		d.done = nil
		return ctx.Err()
	}

	d.cmd = nil
	d.done = nil
	return nil
}

func signalProcess(cmd *exec.Cmd, sig syscall.Signal) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	if cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid {
		if err := syscall.Kill(-cmd.Process.Pid, sig); err == nil || errors.Is(err, syscall.ESRCH) {
			return nil
		}
	}
	if err := cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// Close stops a running process. It is safe to call more than once.
func (d *ProcessDriver) Close(ctx context.Context) error {
	if err := d.lockOp(ctx); err != nil {
		return err
	}
	defer d.unlockOp()
	from := d.getState()
	if from == StateUnloaded {
		return nil
	}
	d.setState(StateStopping)
	err := d.stopProcessLocked(ctx)
	d.setState(StateUnloaded)
	return err
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		return 0, errors.New("unexpected listener address type")
	}
	return addr.Port, nil
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
