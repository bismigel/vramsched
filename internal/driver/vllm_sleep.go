package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// SleepHTTPOptions configures a vLLM/Radiance sleep-capable HTTP driver.
type SleepHTTPOptions struct {
	ID                   string
	Endpoint             string
	VRAMRequiredMB       int64
	HostRAMRequiredMB    int64
	Client               *http.Client
	HealthPath           string
	HealthInterval       time.Duration
	ReloadOnUnknownSleep *bool
}

// SleepHTTPDriver manages a vLLM/Radiance server via its HTTP sleep/wake API.
// It expects the server to run with VLLM_SERVER_DEV_MODE=1 and
// --enable-sleep-mode.
type SleepHTTPDriver struct {
	id                   string
	endpoint             string
	vramRequiredMB       int64
	hostRAMRequiredMB    int64
	client               *http.Client
	healthPath           string
	healthInterval       time.Duration
	reloadOnUnknownSleep bool

	opMu            chan struct{} // ctx-aware mutex serializing wake/sleep operations
	stateMu         chan struct{} // guards sleepLevel/sleepLevelKnown
	sleepLevel      int           // 0 active, 1 SleepingL1, 2 SleepingL2
	sleepLevelKnown bool
}

var _ EngineDriver = (*SleepHTTPDriver)(nil)

// NewSleepHTTPDriver validates options and returns a sleep HTTP driver.
func NewSleepHTTPDriver(opts SleepHTTPOptions) (*SleepHTTPDriver, error) {
	if strings.TrimSpace(opts.ID) == "" {
		return nil, errors.New("sleep http driver: id is required")
	}
	u, err := url.Parse(opts.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("sleep http driver: invalid http(s) endpoint %q", opts.Endpoint)
	}
	if opts.VRAMRequiredMB < 0 || opts.HostRAMRequiredMB < 0 {
		return nil, errors.New("sleep http driver: memory requirements must be >= 0")
	}
	client := opts.Client
	if client == nil {
		// No hardcoded client timeout: wake-up / reload_weights calls can take
		// several minutes. Requests obey the caller's ctx deadline instead.
		client = &http.Client{}
	}
	healthPath := opts.HealthPath
	if healthPath == "" {
		healthPath = "/health"
	}
	healthInterval := opts.HealthInterval
	if healthInterval <= 0 {
		healthInterval = 200 * time.Millisecond
	}
	reloadOnUnknown := true
	if opts.ReloadOnUnknownSleep != nil {
		reloadOnUnknown = *opts.ReloadOnUnknownSleep
	}
	return &SleepHTTPDriver{
		id:                   opts.ID,
		endpoint:             strings.TrimRight(opts.Endpoint, "/"),
		vramRequiredMB:       opts.VRAMRequiredMB,
		hostRAMRequiredMB:    opts.HostRAMRequiredMB,
		client:               client,
		healthPath:           healthPath,
		healthInterval:       healthInterval,
		reloadOnUnknownSleep: reloadOnUnknown,
		opMu:                 make(chan struct{}, 1),
		stateMu:              make(chan struct{}, 1),
	}, nil
}

func (d *SleepHTTPDriver) ID() string { return d.id }

func (d *SleepHTTPDriver) lockOp(ctx context.Context) error {
	select {
	case d.opMu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *SleepHTTPDriver) unlockOp() { <-d.opMu }

func (d *SleepHTTPDriver) getSleepState() (level int, known bool) {
	d.stateMu <- struct{}{}
	defer func() { <-d.stateMu }()
	return d.sleepLevel, d.sleepLevelKnown
}

func (d *SleepHTTPDriver) setSleepState(level int, known bool) {
	d.stateMu <- struct{}{}
	d.sleepLevel = level
	d.sleepLevelKnown = known
	<-d.stateMu
}

// State queries GET /is_sleeping. The driver remembers the last sleep level it
// requested so a sleeping server is reported as SleepingL1 or SleepingL2; an
// unknown sleeping server defaults to SleepingL1.
func (d *SleepHTTPDriver) State(ctx context.Context) (State, error) {
	sleeping, err := d.isSleeping(ctx)
	if err != nil {
		return "", err
	}
	if !sleeping {
		d.setSleepState(0, true)
		return StateActive, nil
	}
	level, known := d.getSleepState()
	if known && level == 2 {
		return StateSleepingL2, nil
	}
	return StateSleepingL1, nil
}

func (d *SleepHTTPDriver) isSleeping(ctx context.Context) (bool, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.endpoint+"/is_sleeping", nil)
	if err != nil {
		return false, err
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("sleep http driver %s: GET /is_sleeping: %w", d.id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("sleep http driver %s: GET /is_sleeping: status %d", d.id, resp.StatusCode)
	}
	var payload struct {
		IsSleeping *bool `json:"is_sleeping"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return false, fmt.Errorf("sleep http driver %s: decode /is_sleeping: %w", d.id, err)
	}
	if payload.IsSleeping == nil {
		return false, fmt.Errorf("sleep http driver %s: /is_sleeping missing is_sleeping field", d.id)
	}
	return *payload.IsSleeping, nil
}

// Acquire wakes the server. Waking from known Level 2 (or an unknown sleeping
// level when ReloadOnUnknownSleep is enabled) follows /wake_up with
// collective_rpc reload_weights and reset_prefix_cache, then waits for health.
func (d *SleepHTTPDriver) Acquire(ctx context.Context) (string, error) {
	if err := d.lockOp(ctx); err != nil {
		return "", err
	}
	defer d.unlockOp()

	level, known := d.getSleepState()
	if !known || level == 0 {
		sleeping, err := d.isSleeping(ctx)
		if err != nil {
			return "", err
		}
		if !sleeping {
			d.setSleepState(0, true)
			return d.endpoint, nil
		}
	}

	if err := d.post(ctx, "/wake_up", nil); err != nil {
		return "", err
	}
	needReload := level == 2 || (!known && d.reloadOnUnknownSleep)
	if needReload {
		if err := d.postJSON(ctx, "/collective_rpc", map[string]any{"method": "reload_weights"}); err != nil {
			return "", fmt.Errorf("sleep http driver %s: reload_weights: %w", d.id, err)
		}
		if err := d.post(ctx, "/reset_prefix_cache", nil); err != nil {
			return "", fmt.Errorf("sleep http driver %s: reset_prefix_cache: %w", d.id, err)
		}
	}
	if err := d.waitHealthy(ctx); err != nil {
		return "", err
	}
	d.setSleepState(0, true)
	return d.endpoint, nil
}

func (d *SleepHTTPDriver) waitHealthy(ctx context.Context) error {
	url := d.endpoint + d.healthPath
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
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}
	if probe() {
		return nil
	}
	ticker := time.NewTicker(d.healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("sleep http driver %s: health check %s: %w", d.id, url, ctx.Err())
		case <-ticker.C:
			if probe() {
				return nil
			}
		}
	}
}

// Release sleeps the server at the requested level. Unloaded maps to Level 2
// because vLLM's process remains resident while its weights are discarded.
func (d *SleepHTTPDriver) Release(ctx context.Context, target State) error {
	if err := d.lockOp(ctx); err != nil {
		return err
	}
	defer d.unlockOp()

	if !IsRestingState(target) {
		return fmt.Errorf("%w: %s", ErrUnsupportedTarget, target)
	}
	level := 1
	if target == StateSleepingL2 || target == StateUnloaded {
		level = 2
	}
	if err := d.post(ctx, fmt.Sprintf("/sleep?level=%d", level), nil); err != nil {
		return err
	}
	d.setSleepState(level, true)
	return nil
}

func (d *SleepHTTPDriver) post(ctx context.Context, path string, body []byte) error {
	var r io.Reader
	if body != nil {
		r = strings.NewReader(string(body))
	} else {
		r = strings.NewReader("")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("sleep http driver %s: POST %s: %w", d.id, path, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("sleep http driver %s: POST %s: status %d", d.id, path, resp.StatusCode)
	}
	return nil
}

func (d *SleepHTTPDriver) postJSON(ctx context.Context, path string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return d.post(ctx, path, data)
}

func (d *SleepHTTPDriver) VRAMRequiredMB() int64    { return d.vramRequiredMB }
func (d *SleepHTTPDriver) HostRAMRequiredMB() int64 { return d.hostRAMRequiredMB }
func (d *SleepHTTPDriver) IsPinned() bool           { return false }

// SupportsState reports L1, L2, and Unloaded (mapped to L2) support.
func (d *SleepHTTPDriver) SupportsState(target State) bool { return IsRestingState(target) }

// Endpoint returns the base URL.
func (d *SleepHTTPDriver) Endpoint() string { return d.endpoint }
