// Package manager implements the per-model finite state machine, priority
// queue, thundering-herd coalescing, and in-flight reference counting.
package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/obs"
)

var (
	// ErrModelNotFound is returned for an unknown model id.
	ErrModelNotFound = errors.New("model not found")
	// ErrPinned is returned when eviction targets a pinned model.
	ErrPinned = errors.New("model is pinned")
	// ErrInFlight is returned when eviction targets a model with active requests.
	ErrInFlight = errors.New("model has in-flight requests")
	// ErrBusy is returned when a transition is already in progress.
	ErrBusy = errors.New("model transition in progress")
	// ErrNotEvictable is returned when a model cannot be released from its state.
	ErrNotEvictable = errors.New("model is not in an evictable state")
	// ErrQueueFull is returned when a model's pending waiter queue is at capacity.
	ErrQueueFull = errors.New("model queue is full")
)

// Admitter checks admission (eviction/capacity) before a model is woken.
type Admitter interface {
	AdmitModel(ctx context.Context, modelID string, vramMB, hostRAMMB int64) error
}

// AdmitParams carries priority, GPU targeting, cancellation, and admission
// callback information for the priority-aware admission path.
type AdmitParams struct {
	ModelID     string
	GPU         string
	VRAMMB      int64
	HostRAMMB   int64
	Priority    Priority
	Warm        bool
	ShouldAbort func() bool
	// OnAdmitted is invoked by the admitter while its per-GPU lock is held,
	// after capacity is confirmed, so the model transitions to Starting before
	// another admission can read stale telemetry.
	OnAdmitted func(resolvedGPU string) error
}

// PriorityAdmitter is an optional extension of Admitter.
type PriorityAdmitter interface {
	AdmitWithParams(ctx context.Context, params AdmitParams) (resolvedGPU string, err error)
}

// RestingTargetSelector chooses a resting state for an idle Active model using
// live host/GPU telemetry (e.g. MemAvailable for SleepingL1 vs SleepingL2).
type RestingTargetSelector func(ctx context.Context, snap ModelSnapshot) (driver.State, bool)

// StateChangeHook is invoked after a model transitions state.
type StateChangeHook func(modelID string, from, to driver.State)

// IdleExemptFunc reports whether a model should be skipped by idle-TTL
// sweeping (for example, the active option of a keep_warm mode).
type IdleExemptFunc func(modelID string) bool

// WarmupFunc runs an optional post-health warmup call before the model becomes
// Active and serves traffic.
type WarmupFunc func(ctx context.Context, endpoint string) error

// ModelOptions configures one managed model.
type ModelOptions struct {
	Driver            driver.EngineDriver
	IdleTTL           time.Duration
	SleepL2TTL        time.Duration
	StartupTimeout    time.Duration
	NodeSelector      map[string]string
	GPU               string
	MaxQueueDepth     int
	CancelOrphanWakes *bool
	Warmup            WarmupFunc
}

// ManagerOptions configures a Manager.
type ManagerOptions struct {
	Models  []ModelOptions
	Metrics *obs.Metrics
	Logger  *slog.Logger
}

// Manager owns all per-model FSMs and implements admission/eviction hooks.
type Manager struct {
	mu              sync.RWMutex
	models          map[string]*Model
	order           []string
	admitMu         sync.RWMutex
	admitter        Admitter
	restingSelector RestingTargetSelector
	onStateChange   StateChangeHook
	idleExempt      IdleExemptFunc
	metrics         *obs.Metrics
	logger          *slog.Logger
	seq             atomic.Uint64
}

// NewManager creates a Manager and initializes each model's state from its
// driver (falling back to Unloaded if the driver state cannot be read).
func NewManager(opts ManagerOptions) (*Manager, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	m := &Manager{
		models:  make(map[string]*Model),
		metrics: opts.Metrics,
		logger:  logger,
	}
	for _, mo := range opts.Models {
		if mo.Driver == nil {
			return nil, errors.New("manager: model driver is required")
		}
		id := mo.Driver.ID()
		if id == "" {
			return nil, errors.New("manager: model driver id is required")
		}
		if _, dup := m.models[id]; dup {
			return nil, fmt.Errorf("manager: duplicate model id %q", id)
		}
		if mo.IdleTTL <= 0 {
			mo.IdleTTL = 5 * time.Minute
		}
		if mo.SleepL2TTL <= 0 {
			mo.SleepL2TTL = mo.IdleTTL
		}
		if mo.StartupTimeout <= 0 {
			mo.StartupTimeout = 2 * time.Minute
		}
		model := newModel(m, mo)
		m.models[id] = model
		m.order = append(m.order, id)
	}
	return m, nil
}

// SetAdmitter installs the pre-wake admission/eviction controller.
func (m *Manager) SetAdmitter(a Admitter) {
	m.admitMu.Lock()
	m.admitter = a
	m.admitMu.Unlock()
}

// SetRestingTargetSelector installs the telemetry-aware resting-state chooser.
func (m *Manager) SetRestingTargetSelector(fn RestingTargetSelector) {
	m.mu.Lock()
	m.restingSelector = fn
	m.mu.Unlock()
}

// SetOnStateChange installs a state-transition hook (used by node agents to
// push immediate heartbeats). The hook is always called outside internal locks.
func (m *Manager) SetOnStateChange(fn StateChangeHook) {
	m.mu.Lock()
	m.onStateChange = fn
	m.mu.Unlock()
}

// SetIdleExempt installs a predicate that exempts models from idle-TTL
// sweeping (for example, the active option of a keep_warm mode).
func (m *Manager) SetIdleExempt(fn IdleExemptFunc) {
	m.mu.Lock()
	m.idleExempt = fn
	m.mu.Unlock()
}

func (m *Manager) isIdleExempt(modelID string) bool {
	m.mu.RLock()
	fn := m.idleExempt
	m.mu.RUnlock()
	if fn == nil {
		return false
	}
	return fn(modelID)
}

func (m *Manager) notifyStateChange(modelID string, from, to driver.State) {
	m.mu.RLock()
	fn := m.onStateChange
	m.mu.RUnlock()
	if fn != nil {
		fn(modelID, from, to)
	}
}

func (m *Manager) getRestingSelector() RestingTargetSelector {
	m.mu.RLock()
	fn := m.restingSelector
	m.mu.RUnlock()
	return fn
}

func (m *Manager) admit(ctx context.Context, params AdmitParams) (string, error) {
	m.admitMu.RLock()
	a := m.admitter
	m.admitMu.RUnlock()
	if a == nil {
		return "", nil
	}
	if pa, ok := a.(PriorityAdmitter); ok {
		return pa.AdmitWithParams(ctx, params)
	}
	return "", a.AdmitModel(ctx, params.ModelID, params.VRAMMB, params.HostRAMMB)
}

func (m *Manager) get(id string) (*Model, error) {
	m.mu.RLock()
	model := m.models[id]
	m.mu.RUnlock()
	if model == nil {
		return nil, ErrModelNotFound
	}
	return model, nil
}

// HasModel reports whether id is configured locally.
func (m *Manager) HasModel(id string) bool {
	m.mu.RLock()
	_, ok := m.models[id]
	m.mu.RUnlock()
	return ok
}

// ModelIDs returns configured model ids in config order.
func (m *Manager) ModelIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]string(nil), m.order...)
}

// ModelGPU returns the resolved (or configured) GPU spec for modelID.
func (m *Manager) ModelGPU(modelID string) string {
	model, err := m.get(modelID)
	if err != nil {
		return ""
	}
	snap := model.snapshot()
	return snap.GPU
}

// Acquire obtains an endpoint for modelID and increments in-flight count. It
// coalesces concurrent wakeups so only one goroutine calls driver.Acquire.
func (m *Manager) Acquire(ctx context.Context, modelID string, pri Priority) (string, error) {
	model, err := m.get(modelID)
	if err != nil {
		return "", err
	}
	start := time.Now()
	ctx, span := obs.StartSpan(ctx, "scheduler.queue_wait",
		attribute.String("langfuse.observation.metadata.model", modelID),
		attribute.String("langfuse.observation.metadata.priority", pri.String()),
	)
	endpoint, err := model.acquire(ctx, pri, m.seq.Add(1))
	span.End()
	m.metrics.ObserveQueueWait(modelID, pri.String(), time.Since(start).Seconds())
	return endpoint, err
}

// Release decrements the in-flight count for modelID and updates last-used time.
func (m *Manager) Release(modelID string) error {
	model, err := m.get(modelID)
	if err != nil {
		return err
	}
	model.releaseInFlight()
	return nil
}

// Wake pre-warms a model without keeping an in-flight request open.
func (m *Manager) Wake(ctx context.Context, modelID string, pri Priority) error {
	_, err := m.Acquire(ctx, modelID, pri)
	if err != nil {
		return err
	}
	return m.Release(modelID)
}

// HandleUnexpectedExit resets an Active model whose backing process crashed to
// Unloaded, notifies state-change observers, and dispatches queued waiters.
func (m *Manager) HandleUnexpectedExit(modelID string, cause error) {
	model, err := m.get(modelID)
	if err != nil {
		return
	}
	model.mu.Lock()
	if model.state != driver.StateActive || model.transition != nil {
		model.mu.Unlock()
		return
	}
	from := model.state
	model.state = driver.StateUnloaded
	model.stateSince.Store(time.Now().UnixNano())
	model.endpoint = ""
	model.resolvedGPU = ""
	model.mu.Unlock()
	m.logger.Warn("model process exited unexpectedly", "model", modelID, "error", cause)
	m.notifyStateChange(modelID, from, driver.StateUnloaded)
	model.mu.Lock()
	model.dispatchLocked()
	model.mu.Unlock()
}

// Evict releases a model to target (SleepingL1, SleepingL2, or Unloaded),
// refusing if pinned, in flight, busy, or invalid.
func (m *Manager) Evict(ctx context.Context, modelID string, target driver.State) error {
	model, err := m.get(modelID)
	if err != nil {
		return err
	}
	return model.evict(ctx, target)
}

// SupportsState reports whether modelID's driver supports Release to target.
func (m *Manager) SupportsState(modelID string, target driver.State) bool {
	model, err := m.get(modelID)
	if err != nil {
		return false
	}
	return driver.SupportsState(model.driver, target)
}

// ModelState returns the current state of one model.
func (m *Manager) ModelState(modelID string) (driver.State, error) {
	model, err := m.get(modelID)
	if err != nil {
		return "", err
	}
	return model.snapshot().State, nil
}

// ModelSnapshot returns a point-in-time snapshot of one model.
func (m *Manager) ModelSnapshot(modelID string) (ModelSnapshot, bool) {
	m.mu.RLock()
	model := m.models[modelID]
	m.mu.RUnlock()
	if model == nil {
		return ModelSnapshot{}, false
	}
	return model.snapshot(), true
}

// WakeBenchmark summarizes recent in-memory wake and warmup durations for a
// model, used to estimate the remaining time of an in-progress wake.
type WakeBenchmark struct {
	Samples              int     `json:"samples"`
	AverageSeconds       float64 `json:"average_seconds"`
	WarmupSamples        int     `json:"warmup_samples,omitempty"`
	AverageWarmupSeconds float64 `json:"average_warmup_seconds,omitempty"`
}

// ModelSnapshot is an immutable view of one model's state and counters.
type ModelSnapshot struct {
	ID                       string            `json:"id"`
	State                    driver.State      `json:"state"`
	Pinned                   bool              `json:"pinned"`
	InFlight                 int64             `json:"in_flight"`
	Queued                   int               `json:"queued"`
	Endpoint                 string            `json:"endpoint,omitempty"`
	GPU                      string            `json:"gpu,omitempty"`
	VRAMRequiredMB           int64             `json:"vram_required_mb"`
	HostRAMRequiredMB        int64             `json:"host_ram_required_mb"`
	LastUsed                 time.Time         `json:"last_used"`
	StateSince               time.Time         `json:"state_since"`
	Transition               string            `json:"transition,omitempty"`
	TransitionPhase          string            `json:"transition_phase,omitempty"`
	TransitionStartedAt      *time.Time        `json:"transition_started_at,omitempty"`
	TransitionPhaseStartedAt *time.Time        `json:"transition_phase_started_at,omitempty"`
	WakeBenchmark            *WakeBenchmark    `json:"wake_benchmark,omitempty"`
	NodeSelector             map[string]string `json:"node_selector,omitempty"`
}

// Snapshots returns snapshots of every model in configuration order.
func (m *Manager) Snapshots() []ModelSnapshot {
	m.mu.RLock()
	ids := append([]string(nil), m.order...)
	models := make([]*Model, 0, len(ids))
	for _, id := range ids {
		models = append(models, m.models[id])
	}
	m.mu.RUnlock()
	out := make([]ModelSnapshot, 0, len(models))
	for _, model := range models {
		out = append(out, model.snapshot())
	}
	return out
}

// ModelStates returns lightweight states for Prometheus export.
func (m *Manager) ModelStates() []obs.ModelState {
	snaps := m.Snapshots()
	out := make([]obs.ModelState, 0, len(snaps))
	for _, s := range snaps {
		out = append(out, obs.ModelState{Model: s.ID, State: string(s.State)})
	}
	return out
}

// SweepIdle applies idle-TTL transitions to all non-pinned models.
func (m *Manager) SweepIdle(ctx context.Context, now time.Time) {
	selector := m.getRestingSelector()
	for _, snap := range m.Snapshots() {
		if snap.Pinned || snap.InFlight > 0 || snap.Transition != "" || snap.Queued > 0 {
			continue
		}
		if m.isIdleExempt(snap.ID) {
			continue
		}
		model, err := m.get(snap.ID)
		if err != nil {
			continue
		}
		var target driver.State
		switch snap.State {
		case driver.StateActive:
			if now.Sub(snap.LastUsed) < model.idleTTL {
				continue
			}
			if selector != nil {
				if chosen, ok := selector(ctx, snap); ok {
					target = chosen
				}
			}
			if target == "" {
				if driver.SupportsState(model.driver, driver.StateSleepingL1) {
					target = driver.StateSleepingL1
				} else if driver.SupportsState(model.driver, driver.StateUnloaded) {
					target = driver.StateUnloaded
				}
			}
		case driver.StateSleepingL1:
			if now.Sub(snap.StateSince) < model.sleepL2TTL {
				continue
			}
			if driver.SupportsState(model.driver, driver.StateSleepingL2) {
				target = driver.StateSleepingL2
			} else if driver.SupportsState(model.driver, driver.StateUnloaded) {
				target = driver.StateUnloaded
			}
		}
		if target == "" {
			continue
		}
		if err := m.Evict(ctx, snap.ID, target); err != nil && !errors.Is(err, ErrBusy) && !errors.Is(err, ErrInFlight) {
			m.logger.Warn("idle sweep failed", "model", snap.ID, "target", target, "error", err)
		} else if err == nil {
			m.metrics.IncEviction(snap.ID, string(target))
		}
	}
}

// Close closes any drivers that implement Close(context.Context) error.
func (m *Manager) Close(ctx context.Context) error {
	var firstErr error
	for _, id := range m.ModelIDs() {
		model, err := m.get(id)
		if err != nil {
			continue
		}
		if closer, ok := model.driver.(interface{ Close(context.Context) error }); ok {
			if err := closer.Close(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Model is one model's FSM, queue, and counters.
type Model struct {
	manager           *Manager
	id                string
	driver            driver.EngineDriver
	idleTTL           time.Duration
	sleepL2TTL        time.Duration
	startupTimeout    time.Duration
	nodeSelector      map[string]string
	gpu               string
	resolvedGPU       string
	maxQueueDepth     int
	cancelOrphanWakes bool
	warmup            WarmupFunc
	metrics           *obs.Metrics
	logger            *slog.Logger

	mu         sync.Mutex
	state      driver.State
	endpoint   string
	transition *transition
	waiters    waiterQueue

	inFlight        atomic.Int64
	lastUsed        atomic.Int64
	stateSince      atomic.Int64
	wakeDurations   []time.Duration
	warmupDurations []time.Duration
}

const maxBenchmarkSamples = 8

type transitionKind int

const (
	transitionWake transitionKind = iota + 1
	transitionSleep
)

type transition struct {
	kind           transitionKind
	from           driver.State
	target         driver.State
	startedAt      time.Time
	phase          string
	phaseStartedAt time.Time
}

// allowedTransitions is the strict FSM transition table.
var allowedTransitions = map[driver.State]map[driver.State]bool{
	driver.StateUnloaded: {
		driver.StateStarting: true,
	},
	driver.StateStarting: {
		driver.StateActive: true,
		// Rollback targets when wake/admission fails.
		driver.StateUnloaded:   true,
		driver.StateSleepingL1: true,
		driver.StateSleepingL2: true,
	},
	driver.StateActive: {
		driver.StateSleepingL1: true,
		driver.StateSleepingL2: true,
		driver.StateStopping:   true,
	},
	driver.StateSleepingL1: {
		driver.StateStarting:   true,
		driver.StateSleepingL2: true,
		driver.StateStopping:   true,
	},
	driver.StateSleepingL2: {
		driver.StateStarting: true,
		driver.StateStopping: true,
	},
	driver.StateStopping: {
		driver.StateUnloaded: true,
		// Rollback targets when a stop/release call fails.
		driver.StateActive:     true,
		driver.StateSleepingL1: true,
		driver.StateSleepingL2: true,
	},
}

func canTransition(from, to driver.State) bool {
	if from == to {
		return true
	}
	return allowedTransitions[from][to]
}

func newModel(mgr *Manager, opts ModelOptions) *Model {
	now := time.Now()
	state := driver.StateUnloaded
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	if s, err := opts.Driver.State(ctx); err == nil && s.Valid() {
		state = s
	} else if err != nil {
		mgr.logger.Warn("initial driver state unavailable; assuming Unloaded",
			"model", opts.Driver.ID(), "error", err)
	}
	cancel()

	endpoint := ""
	if state == driver.StateActive {
		if ep, ok := opts.Driver.(interface{ Endpoint() string }); ok {
			endpoint = ep.Endpoint()
		}
	}
	cancelOrphan := true
	if opts.CancelOrphanWakes != nil {
		cancelOrphan = *opts.CancelOrphanWakes
	}
	m := &Model{
		manager:           mgr,
		id:                opts.Driver.ID(),
		driver:            opts.Driver,
		idleTTL:           opts.IdleTTL,
		sleepL2TTL:        opts.SleepL2TTL,
		startupTimeout:    opts.StartupTimeout,
		nodeSelector:      cloneSelector(opts.NodeSelector),
		gpu:               opts.GPU,
		maxQueueDepth:     opts.MaxQueueDepth,
		cancelOrphanWakes: cancelOrphan,
		warmup:            opts.Warmup,
		metrics:           mgr.metrics,
		logger:            mgr.logger,
		state:             state,
		endpoint:          endpoint,
	}
	m.lastUsed.Store(now.UnixNano())
	m.stateSince.Store(now.UnixNano())
	return m
}

func cloneSelector(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (m *Model) touchLocked() {
	m.lastUsed.Store(time.Now().UnixNano())
}

func (m *Model) transitionStateLocked(to driver.State) error {
	if m.state == to {
		return nil
	}
	if !canTransition(m.state, to) {
		return fmt.Errorf("%w: %s -> %s", driver.ErrInvalidTransition, m.state, to)
	}
	m.state = to
	m.stateSince.Store(time.Now().UnixNano())
	return nil
}

func (m *Model) snapshot() ModelSnapshot {
	m.mu.Lock()
	state := m.state
	endpoint := m.endpoint
	queued := m.waiters.len()
	gpu := m.resolvedGPU
	if gpu == "" {
		gpu = m.gpu
	}
	trans := ""
	phase := ""
	var transStarted, phaseStarted *time.Time
	if m.transition != nil {
		if m.transition.kind == transitionWake {
			trans = "wake"
		} else {
			trans = "sleep"
		}
		phase = m.transition.phase
		if !m.transition.startedAt.IsZero() {
			t := m.transition.startedAt
			transStarted = &t
		}
		if !m.transition.phaseStartedAt.IsZero() {
			t := m.transition.phaseStartedAt
			phaseStarted = &t
		}
	}
	var bench *WakeBenchmark
	if len(m.wakeDurations) > 0 {
		bench = &WakeBenchmark{
			Samples:        len(m.wakeDurations),
			AverageSeconds: avgDurationSeconds(m.wakeDurations),
		}
		if len(m.warmupDurations) > 0 {
			bench.WarmupSamples = len(m.warmupDurations)
			bench.AverageWarmupSeconds = avgDurationSeconds(m.warmupDurations)
		}
	}
	m.mu.Unlock()
	return ModelSnapshot{
		ID:                       m.id,
		State:                    state,
		Pinned:                   m.driver.IsPinned(),
		InFlight:                 m.inFlight.Load(),
		Queued:                   queued,
		Endpoint:                 endpoint,
		GPU:                      gpu,
		VRAMRequiredMB:           m.driver.VRAMRequiredMB(),
		HostRAMRequiredMB:        m.driver.HostRAMRequiredMB(),
		LastUsed:                 time.Unix(0, m.lastUsed.Load()),
		StateSince:               time.Unix(0, m.stateSince.Load()),
		Transition:               trans,
		TransitionPhase:          phase,
		TransitionStartedAt:      transStarted,
		TransitionPhaseStartedAt: phaseStarted,
		WakeBenchmark:            bench,
		NodeSelector:             cloneSelector(m.nodeSelector),
	}
}

func avgDurationSeconds(samples []time.Duration) float64 {
	if len(samples) == 0 {
		return 0
	}
	var total time.Duration
	for _, d := range samples {
		total += d
	}
	return total.Seconds() / float64(len(samples))
}

func appendSampleLocked(samples []time.Duration, d time.Duration) []time.Duration {
	samples = append(samples, d)
	if len(samples) > maxBenchmarkSamples {
		samples = samples[len(samples)-maxBenchmarkSamples:]
	}
	return samples
}

func (m *Model) setTransitionPhaseLocked(op *transition, phase string) {
	if m.transition != op {
		return
	}
	op.phase = phase
	op.phaseStartedAt = time.Now().UTC()
}

func (m *Model) maxPriorityLocked() Priority {
	best := PriorityAPI
	for _, w := range m.waiters.items {
		if w.canceled || w.ctx.Err() != nil {
			continue
		}
		if w.priority > best {
			best = w.priority
		}
	}
	return best
}

func (m *Model) acquire(ctx context.Context, pri Priority, seq uint64) (string, error) {
	m.mu.Lock()
	m.waiters.purgeCanceled()
	grantableNow := m.state == driver.StateActive && m.transition == nil
	if m.maxQueueDepth > 0 && pri != PriorityInteractive &&
		!grantableNow && m.waiters.len() >= m.maxQueueDepth {
		m.mu.Unlock()
		return "", ErrQueueFull
	}
	warm := m.state == driver.StateActive && m.transition == nil
	w := &waiter{
		ctx:      ctx,
		priority: pri,
		seq:      seq,
		arrival:  time.Now(),
		warm:     warm,
		result:   make(chan waitResult, 1),
	}
	m.waiters.add(w)
	m.dispatchLocked()
	m.mu.Unlock()

	select {
	case res := <-w.result:
		return res.endpoint, res.err
	case <-ctx.Done():
		m.mu.Lock()
		if w.granted {
			// The dispatcher already incremented inFlight and buffered a result.
			res := <-w.result
			if res.err == nil {
				m.releaseInFlightLocked()
			}
			m.mu.Unlock()
			return "", ctx.Err()
		}
		w.canceled = true
		m.waiters.remove(w)
		m.mu.Unlock()
		return "", ctx.Err()
	}
}

func (m *Model) releaseInFlight() {
	m.mu.Lock()
	m.releaseInFlightLocked()
	m.mu.Unlock()
}

func (m *Model) releaseInFlightLocked() {
	for {
		n := m.inFlight.Load()
		if n <= 0 {
			return
		}
		if m.inFlight.CompareAndSwap(n, n-1) {
			m.touchLocked()
			return
		}
	}
}

func (m *Model) dispatchLocked() {
	m.waiters.purgeCanceled()
	if m.transition != nil || m.waiters.len() == 0 {
		return
	}
	switch m.state {
	case driver.StateActive:
		m.grantWaitersLocked()
	case driver.StateUnloaded, driver.StateSleepingL1, driver.StateSleepingL2:
		// Start exactly one wake goroutine for all queued waiters.
		now := time.Now().UTC()
		op := &transition{
			kind:           transitionWake,
			from:           m.state,
			startedAt:      now,
			phase:          "admission",
			phaseStartedAt: now,
		}
		m.transition = op
		parent := context.Background()
		for _, w := range m.waiters.items {
			if w.ctx.Err() == nil {
				parent = context.WithoutCancel(w.ctx)
				break
			}
		}
		go m.runWake(op, parent)
	default:
		// Starting/Stopping without a transition is not expected; leave queued.
	}
}

func (m *Model) grantWaitersLocked() {
	m.waiters.sort()
	for _, w := range m.waiters.items {
		if w.canceled || w.granted {
			continue
		}
		if w.ctx.Err() != nil {
			w.canceled = true
			continue
		}
		w.granted = true
		m.inFlight.Add(1)
		m.touchLocked()
		w.result <- waitResult{endpoint: m.endpoint}
	}
	m.waiters.items = nil
}

func (m *Model) failWaitersLocked(err error) {
	m.waiters.sort()
	for _, w := range m.waiters.items {
		if w.granted || w.canceled {
			continue
		}
		w.canceled = true
		w.result <- waitResult{err: err}
	}
	m.waiters.items = nil
}

func (m *Model) runWake(op *transition, parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, m.startupTimeout)
	defer cancel()

	start := time.Now()
	ctx, span := obs.StartSpan(ctx, "scheduler.wake_model",
		attribute.String("langfuse.observation.metadata.model", m.id),
		attribute.Int64("langfuse.observation.metadata.vram_mb", m.driver.VRAMRequiredMB()),
	)
	defer span.End()

	m.mu.Lock()
	pri := m.maxPriorityLocked()
	gpuSpec := m.gpu
	m.mu.Unlock()

	shouldAbort := func() bool {
		if !m.cancelOrphanWakes {
			return false
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		m.waiters.purgeCanceled()
		return m.waiters.len() == 0
	}

	admitted := false
	var resolvedGPU string
	onAdmitted := func(gpu string) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.transition != op {
			return context.Canceled
		}
		if err := m.transitionStateLocked(driver.StateStarting); err != nil {
			return err
		}
		if gpu != "" {
			resolvedGPU = gpu
		}
		admitted = true
		return nil
	}

	_, err := m.manager.admit(ctx, AdmitParams{
		ModelID:     m.id,
		GPU:         gpuSpec,
		VRAMMB:      m.driver.VRAMRequiredMB(),
		HostRAMMB:   m.driver.HostRAMRequiredMB(),
		Priority:    pri,
		ShouldAbort: shouldAbort,
		OnAdmitted:  onAdmitted,
	})
	if err != nil {
		m.finishFailedWake(op, err)
		return
	}

	m.mu.Lock()
	alreadyAdmitted := admitted
	m.mu.Unlock()
	if !alreadyAdmitted {
		if err := onAdmitted(""); err != nil {
			m.finishFailedWake(op, err)
			return
		}
	}

	// Abort an orphan wake if every waiter cancelled while admission ran.
	if shouldAbort() {
		m.mu.Lock()
		if m.transition == op {
			m.transition = nil
			if m.state == driver.StateStarting {
				_ = m.transitionStateLocked(op.from)
			}
		}
		m.mu.Unlock()
		return
	}

	m.mu.Lock()
	if m.transition != op {
		m.mu.Unlock()
		return
	}
	if resolvedGPU != "" {
		m.resolvedGPU = resolvedGPU
	}
	m.mu.Unlock()

	m.mu.Lock()
	m.setTransitionPhaseLocked(op, "starting")
	m.mu.Unlock()

	endpoint, err := m.driver.Acquire(ctx)
	warmupElapsed := time.Duration(0)
	if err == nil && m.warmup != nil {
		m.mu.Lock()
		m.setTransitionPhaseLocked(op, "warmup")
		m.mu.Unlock()
		warmupStart := time.Now()
		if werr := m.warmup(parent, endpoint); werr != nil {
			m.logger.Warn("model warmup failed; proceeding to active",
				"model", m.id, "endpoint", endpoint, "error", werr)
		}
		warmupElapsed = time.Since(warmupStart)
	}
	wakeElapsed := time.Since(start)
	m.metrics.ObserveSwap(m.id, "wake", wakeElapsed.Seconds())

	m.mu.Lock()
	if m.transition != op {
		m.mu.Unlock()
		return
	}
	if err == nil {
		m.wakeDurations = appendSampleLocked(m.wakeDurations, wakeElapsed)
		if m.warmup != nil {
			m.warmupDurations = appendSampleLocked(m.warmupDurations, warmupElapsed)
		}
	}
	m.transition = nil
	if err != nil {
		// Roll back to the resting state we came from.
		_ = m.transitionStateLocked(op.from)
		m.failWaitersLocked(err)
		m.mu.Unlock()
		m.manager.notifyStateChange(m.id, driver.StateStarting, op.from)
		return
	}
	if err := m.transitionStateLocked(driver.StateActive); err != nil {
		_ = m.transitionStateLocked(op.from)
		m.failWaitersLocked(err)
		m.mu.Unlock()
		m.manager.notifyStateChange(m.id, driver.StateStarting, op.from)
		return
	}
	m.endpoint = endpoint
	m.touchLocked()
	m.dispatchLocked()
	m.mu.Unlock()
	m.manager.notifyStateChange(m.id, op.from, driver.StateActive)
}

func (m *Model) finishFailedWake(op *transition, err error) {
	m.mu.Lock()
	if m.transition != op {
		m.mu.Unlock()
		return
	}
	m.transition = nil
	from := m.state
	if m.state == driver.StateStarting {
		_ = m.transitionStateLocked(op.from)
	}
	m.failWaitersLocked(err)
	m.mu.Unlock()
	if from == driver.StateStarting {
		m.manager.notifyStateChange(m.id, from, op.from)
	}
}

func (m *Model) evict(ctx context.Context, target driver.State) error {
	if !driver.IsRestingState(target) {
		return fmt.Errorf("%w: %s", driver.ErrUnsupportedTarget, target)
	}
	if m.driver.IsPinned() {
		return ErrPinned
	}
	if !driver.SupportsState(m.driver, target) {
		return fmt.Errorf("%w: driver %s does not support %s", driver.ErrUnsupportedTarget, m.id, target)
	}

	m.mu.Lock()
	if m.inFlight.Load() > 0 {
		m.mu.Unlock()
		return ErrInFlight
	}
	if m.transition != nil {
		m.mu.Unlock()
		return ErrBusy
	}
	from := m.state
	if from == target {
		m.mu.Unlock()
		return nil
	}
	switch from {
	case driver.StateActive, driver.StateSleepingL1, driver.StateSleepingL2:
	default:
		m.mu.Unlock()
		return fmt.Errorf("%w: state %s", ErrNotEvictable, from)
	}
	now := time.Now().UTC()
	op := &transition{
		kind:           transitionSleep,
		from:           from,
		target:         target,
		startedAt:      now,
		phase:          "evicting",
		phaseStartedAt: now,
	}
	m.transition = op
	if target == driver.StateUnloaded {
		if err := m.transitionStateLocked(driver.StateStopping); err != nil {
			m.transition = nil
			m.mu.Unlock()
			return err
		}
	}
	m.mu.Unlock()

	start := time.Now()
	err := m.driver.Release(ctx, target)
	m.metrics.ObserveSwap(m.id, "sleep", time.Since(start).Seconds())

	m.mu.Lock()
	if m.transition == op {
		m.transition = nil
		if err != nil {
			_ = m.transitionStateLocked(op.from)
			m.dispatchLocked()
			m.mu.Unlock()
			return err
		}
		if target == driver.StateUnloaded {
			if terr := m.transitionStateLocked(driver.StateUnloaded); terr != nil {
				_ = m.transitionStateLocked(op.from)
				m.dispatchLocked()
				m.mu.Unlock()
				return terr
			}
			m.endpoint = ""
			m.resolvedGPU = ""
		} else {
			if terr := m.transitionStateLocked(target); terr != nil {
				_ = m.transitionStateLocked(op.from)
				m.dispatchLocked()
				m.mu.Unlock()
				return terr
			}
		}
		m.dispatchLocked()
		m.mu.Unlock()
		m.manager.notifyStateChange(m.id, from, target)
		return nil
	}
	m.mu.Unlock()
	return err
}
