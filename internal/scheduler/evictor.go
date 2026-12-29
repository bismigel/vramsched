// Package scheduler implements VRAM-aware admission, LRU eviction, idle
// sweeping, and multi-node placement scoring.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/telemetry"
)

var (
	// ErrInsufficientVRAM indicates no target GPU can satisfy the request.
	ErrInsufficientVRAM = errors.New("scheduler: insufficient VRAM on target GPU")
	// ErrInsufficientRAM indicates host RAM cannot satisfy the request.
	ErrInsufficientRAM = errors.New("scheduler: insufficient host RAM")
	// ErrAdmissionAborted indicates the caller asked to abort (all waiters gone).
	ErrAdmissionAborted = errors.New("scheduler: admission aborted")
)

// Blocker identifies a resource holder preventing admission.
// Kind is one of "lease", "model", or "external".
type Blocker struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Owner  string `json:"owner"`
	VRAMMB int64  `json:"vram_mb"`
	State  string `json:"state"`
}

// CapacityError describes a fail-fast capacity shortage together with the
// blockers holding the GPU memory. Kind is "vram" or "ram".
type CapacityError struct {
	Kind       string    `json:"kind"`
	GPUs       []string  `json:"gpus"`
	RequiredMB int64     `json:"required_mb"`
	FreeMB     int64     `json:"free_mb"`
	Blockers   []Blocker `json:"blockers,omitempty"`
}

// Error preserves the legacy sentinel wording so existing callers and proxies
// keep seeing the same message.
func (e *CapacityError) Error() string {
	if e.Kind == "ram" {
		return ErrInsufficientRAM.Error()
	}
	return ErrInsufficientVRAM.Error()
}

// Unwrap maps the typed error back to the legacy sentinel.
func (e *CapacityError) Unwrap() error {
	if e.Kind == "ram" {
		return ErrInsufficientRAM
	}
	return ErrInsufficientVRAM
}

// EvictorOptions configures VRAM admission and LRU eviction.
type EvictorOptions struct {
	Collector              telemetry.Collector
	PollInterval           time.Duration
	EvictionReleaseTimeout time.Duration
	SafetyMarginMB         int64
	RAMBufferMB            int64
	MinActiveDuration      time.Duration
	RequireTelemetry       bool
	Metrics                *obs.Metrics
	Logger                 *slog.Logger
}

// AdmissionRequest describes one model/lease admission request.
type AdmissionRequest struct {
	ModelID     string
	GPU         string // "", "auto", "0", "0,1", UUID, or "name:..."
	VRAMMB      int64
	HostRAMMB   int64
	Priority    manager.Priority
	Warm        bool
	ShouldAbort func() bool
	// OnAdmitted is invoked while the per-GPU admission lock is still held,
	// after capacity is confirmed, so the caller can transition its model to
	// Starting before another admission can observe stale telemetry.
	OnAdmitted func(resolvedGPU string) error
	idleJob    bool
}

// Evictor implements manager.Admitter by sleeping/stopping LRU active models
// until enough live free VRAM is available on the target GPU(s).
type Evictor struct {
	manager                *manager.Manager
	collector              telemetry.Collector
	pollInterval           time.Duration
	evictionReleaseTimeout time.Duration
	safetyMarginMB         int64
	ramBufferMB            int64
	minActiveDuration      time.Duration
	requireTelemetry       bool
	metrics                *obs.Metrics
	logger                 *slog.Logger
	queue                  *gpuAdmissionQueue

	leaseMu          sync.RWMutex
	leaseReserve     func() int64
	leaseReserveGPU  func(string) int64
	leaseBlockersGPU func(string) []Blocker

	gpuMu    sync.RWMutex
	modelGPU func(string) string
}

var _ manager.Admitter = (*Evictor)(nil)

// NewEvictor constructs an Evictor.
func NewEvictor(mgr *manager.Manager, opts EvictorOptions) *Evictor {
	if opts.PollInterval <= 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	if opts.EvictionReleaseTimeout <= 0 {
		opts.EvictionReleaseTimeout = 15 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Evictor{
		manager:                mgr,
		collector:              opts.Collector,
		pollInterval:           opts.PollInterval,
		evictionReleaseTimeout: opts.EvictionReleaseTimeout,
		safetyMarginMB:         opts.SafetyMarginMB,
		ramBufferMB:            opts.RAMBufferMB,
		minActiveDuration:      opts.MinActiveDuration,
		requireTelemetry:       opts.RequireTelemetry,
		metrics:                opts.Metrics,
		logger:                 opts.Logger,
		queue:                  newGPUAdmissionQueue(),
	}
}

// SetLeaseReserve installs a callback returning total VRAM currently reserved
// by active GPU leases.
func (e *Evictor) SetLeaseReserve(fn func() int64) {
	e.leaseMu.Lock()
	e.leaseReserve = fn
	e.leaseMu.Unlock()
}

// SetLeaseReserveByGPU installs a callback returning VRAM reserved on a GPU
// label (e.g. "0", "0,1", or "__all__").
func (e *Evictor) SetLeaseReserveByGPU(fn func(gpu string) int64) {
	e.leaseMu.Lock()
	e.leaseReserveGPU = fn
	e.leaseMu.Unlock()
}

// SetLeaseBlockersByGPU installs a callback returning active lease blockers on
// a GPU label. It is best-effort: failures to populate blockers must never
// block or fail admission.
func (e *Evictor) SetLeaseBlockersByGPU(fn func(gpu string) []Blocker) {
	e.leaseMu.Lock()
	e.leaseBlockersGPU = fn
	e.leaseMu.Unlock()
}

// SetModelGPUResolver installs a callback returning the configured or resolved
// GPU spec for a model id.
func (e *Evictor) SetModelGPUResolver(fn func(modelID string) string) {
	e.gpuMu.Lock()
	e.modelGPU = fn
	e.gpuMu.Unlock()
}

func (e *Evictor) reservedMBForLabel(label string) int64 {
	e.leaseMu.RLock()
	fnGPU := e.leaseReserveGPU
	fn := e.leaseReserve
	e.leaseMu.RUnlock()
	if fnGPU != nil {
		return fnGPU(label)
	}
	if fn != nil {
		return fn()
	}
	return 0
}

func (e *Evictor) modelSpec(ms manager.ModelSnapshot) string {
	e.gpuMu.RLock()
	fn := e.modelGPU
	e.gpuMu.RUnlock()
	if fn != nil {
		if s := fn(ms.ID); s != "" {
			return s
		}
	}
	if ms.NodeSelector != nil {
		if s := ms.NodeSelector["gpu"]; s != "" {
			return s
		}
	}
	return ""
}

func targetLabels(ti targetInfo) []string {
	if len(ti.gpus) > 0 {
		labels := make([]string, 0, len(ti.gpus))
		for _, g := range ti.gpus {
			labels = append(labels, strconv.Itoa(g.Index))
		}
		return labels
	}
	if ti.label != "" {
		return []string{ti.label}
	}
	return []string{"__all__"}
}

func (e *Evictor) vramCapacityError(snap telemetry.Snapshot, ti targetInfo, req AdmissionRequest, requiredMB, freeMB int64) *CapacityError {
	return &CapacityError{
		Kind:       "vram",
		GPUs:       targetLabels(ti),
		RequiredMB: requiredMB,
		FreeMB:     freeMB,
		Blockers:   e.collectBlockers(snap, ti, req),
	}
}

func (e *Evictor) ramCapacityError(req AdmissionRequest, snap telemetry.Snapshot, ti targetInfo) *CapacityError {
	return &CapacityError{
		Kind:       "ram",
		GPUs:       targetLabels(ti),
		RequiredMB: req.HostRAMMB + e.ramBufferMB,
		FreeMB:     snap.MemAvailableMB,
	}
}

func modelOccupiesVRAM(ms manager.ModelSnapshot) bool {
	switch ms.State {
	case driver.StateActive, driver.StateStarting, driver.StateStopping:
		return true
	}
	return ms.Transition != "" && ms.State != driver.StateUnloaded &&
		ms.State != driver.StateSleepingL1 && ms.State != driver.StateSleepingL2
}

// collectBlockers best-effort enumerates lease, model and external VRAM
// holders on the target GPU(s), deduped, largest first. It must never block or
// fail admission.
func (e *Evictor) collectBlockers(snap telemetry.Snapshot, ti targetInfo, req AdmissionRequest) []Blocker {
	e.leaseMu.RLock()
	leaseFn := e.leaseBlockersGPU
	e.leaseMu.RUnlock()

	blockers := make([]Blocker, 0)
	index := make(map[string]int)
	add := func(b Blocker) {
		key := b.Kind + "\x00" + b.ID
		if i, ok := index[key]; ok {
			if b.Kind == "external" {
				blockers[i].VRAMMB += b.VRAMMB
			}
			return
		}
		index[key] = len(blockers)
		blockers = append(blockers, b)
	}

	labels := targetLabels(ti)
	leaseByLabel := make(map[string][]Blocker, len(labels))
	for _, label := range labels {
		if leaseFn == nil {
			continue
		}
		lbs := leaseFn(label)
		leaseByLabel[label] = lbs
		for _, b := range lbs {
			add(b)
		}
	}

	// Model blockers: pinned, in-flight, starting/stopping, or
	// min_active_duration-protected active models on the target GPU(s).
	cooldownBound := e.minActiveDuration > 0 && req.Priority != manager.PriorityInteractive
	now := time.Now()
	for _, ms := range e.manager.Snapshots() {
		if ms.ID == req.ModelID {
			continue
		}
		if !modelMatchesTargets(e.modelSpec(ms), snap.GPUs, ti.gpus) {
			continue
		}
		if ms.VRAMRequiredMB <= 0 {
			continue
		}
		isBlocker := ms.Pinned || ms.InFlight > 0 || ms.Transition != "" ||
			ms.State == driver.StateStarting || ms.State == driver.StateStopping
		if !isBlocker && cooldownBound && ms.State == driver.StateActive &&
			now.Sub(ms.StateSince) < e.minActiveDuration {
			isBlocker = true
		}
		if !isBlocker {
			continue
		}
		add(Blocker{
			Kind:   "model",
			ID:     ms.ID,
			Owner:  "",
			VRAMMB: ms.VRAMRequiredMB,
			State:  string(ms.State),
		})
	}

	// External residual: telemetry used minus model VRAM minus lease VRAM on
	// each target GPU.
	if len(ti.gpus) > 0 {
		for _, g := range ti.gpus {
			label := strconv.Itoa(g.Index)
			one := targetInfoFromGPUs([]telemetry.GPUDevice{g}, snap.GPUs)
			var modelSum int64
			for _, ms := range e.manager.Snapshots() {
				if !modelOccupiesVRAM(ms) {
					continue
				}
				if !modelMatchesTargets(e.modelSpec(ms), snap.GPUs, one.gpus) {
					continue
				}
				modelSum += ms.VRAMRequiredMB
			}
			var leaseSum int64
			if leaseFn != nil {
				for _, b := range leaseByLabel[label] {
					leaseSum += b.VRAMMB
				}
			} else {
				leaseSum = e.reservedMBForLabel(label)
			}
			if residual := g.VRAMUsedMB - modelSum - leaseSum; residual > 0 {
				add(Blocker{Kind: "external", ID: "external", Owner: "", VRAMMB: residual, State: ""})
			}
		}
	} else {
		var modelSum int64
		for _, ms := range e.manager.Snapshots() {
			if !modelOccupiesVRAM(ms) {
				continue
			}
			if !modelMatchesTargets(e.modelSpec(ms), snap.GPUs, ti.gpus) {
				continue
			}
			modelSum += ms.VRAMRequiredMB
		}
		var leaseSum int64
		if leaseFn != nil {
			for _, b := range leaseFn(labels[0]) {
				leaseSum += b.VRAMMB
			}
		} else {
			leaseSum = e.reservedMBForLabel(labels[0])
		}
		if residual := snap.VRAMUsedMB - modelSum - leaseSum; residual > 0 {
			add(Blocker{Kind: "external", ID: "external", Owner: "", VRAMMB: residual, State: ""})
		}
	}

	sort.SliceStable(blockers, func(i, j int) bool {
		if blockers[i].VRAMMB != blockers[j].VRAMMB {
			return blockers[i].VRAMMB > blockers[j].VRAMMB
		}
		if blockers[i].Kind != blockers[j].Kind {
			return blockers[i].Kind < blockers[j].Kind
		}
		return blockers[i].ID < blockers[j].ID
	})
	return blockers
}

func (e *Evictor) collect(ctx context.Context) (telemetry.Snapshot, error) {
	if fc, ok := e.collector.(telemetry.FreshCollector); ok {
		return fc.CollectFresh(ctx)
	}
	return e.collector.Collect(ctx)
}

// AdmitModel implements the original manager.Admitter interface.
func (e *Evictor) AdmitModel(ctx context.Context, modelID string, vramMB, hostRAMMB int64) error {
	_, err := e.Admit(ctx, AdmissionRequest{
		ModelID:   modelID,
		VRAMMB:    vramMB,
		HostRAMMB: hostRAMMB,
		Priority:  manager.PriorityAPI,
	})
	return err
}

// AdmitWithParams implements manager.PriorityAdmitter.
func (e *Evictor) AdmitWithParams(ctx context.Context, params manager.AdmitParams) (string, error) {
	return e.Admit(ctx, AdmissionRequest{
		ModelID:     params.ModelID,
		GPU:         params.GPU,
		VRAMMB:      params.VRAMMB,
		HostRAMMB:   params.HostRAMMB,
		Priority:    params.Priority,
		Warm:        params.Warm,
		ShouldAbort: params.ShouldAbort,
		OnAdmitted:  params.OnAdmitted,
	})
}

// EnsureFree is the legacy entry point used by the lease Capacity interface.
func (e *Evictor) EnsureFree(ctx context.Context, vramMB int64, excludeModel string) error {
	_, err := e.EnsureFreeForGPU(ctx, "", vramMB, 0, "api", excludeModel)
	return err
}

// EnsureFreeForGPU implements lease.GPUCapacity.
func (e *Evictor) EnsureFreeForGPU(ctx context.Context, gpu string, vramMB, hostRAMMB int64, priority string, excludeModel string) (string, error) {
	return e.Admit(ctx, AdmissionRequest{
		ModelID:   excludeModel,
		GPU:       gpu,
		VRAMMB:    vramMB,
		HostRAMMB: hostRAMMB,
		Priority:  manager.ParsePriority(priority),
	})
}

// AdmitIdleJob admits work for one explicitly selected GPU without evicting,
// demoting, or waiting for models to make room. It is intentionally separate
// from ordinary model and lease admission.
func (e *Evictor) AdmitIdleJob(ctx context.Context, req AdmissionRequest) (string, error) {
	if req.VRAMMB <= 0 {
		return "", errors.New("scheduler: idle job requires positive VRAMMB")
	}
	if req.HostRAMMB < 0 {
		return "", errors.New("scheduler: idle job requires nonnegative HostRAMMB")
	}
	if e.safetyMarginMB < 0 {
		return "", errors.New("scheduler: idle job requires nonnegative VRAM safety margin")
	}
	if req.VRAMMB > math.MaxInt64-e.safetyMarginMB {
		return "", errors.New("scheduler: idle job VRAM request plus safety margin overflows int64")
	}
	if e.ramBufferMB < 0 {
		return "", errors.New("scheduler: idle job requires nonnegative host RAM buffer")
	}
	if req.HostRAMMB > 0 && req.HostRAMMB > math.MaxInt64-e.ramBufferMB {
		return "", errors.New("scheduler: idle job host RAM request plus buffer overflows int64")
	}
	gpuIndex, err := strconv.Atoi(req.GPU)
	if err != nil || gpuIndex < 0 || strconv.Itoa(gpuIndex) != req.GPU {
		return "", errors.New("scheduler: idle job GPU must be a canonical nonnegative integer index")
	}
	if req.OnAdmitted == nil {
		return "", errors.New("scheduler: idle job requires OnAdmitted callback")
	}
	req.Priority = manager.PriorityBatch
	req.Warm = false
	req.idleJob = true
	return e.Admit(ctx, req)
}

// Admit performs per-GPU serialized admission with cross-model priority
// ordering, pending Starting VRAM accounting, fail-fast on permanent capacity
// shortages, anti-thrash cooldown, and bounded post-eviction release waits.
func (e *Evictor) Admit(ctx context.Context, req AdmissionRequest) (string, error) {
	if e.collector == nil {
		if req.idleJob {
			return "", errors.New("scheduler: no telemetry collector configured for idle job")
		}
		if e.requireTelemetry {
			return "", errors.New("scheduler: no telemetry collector configured")
		}
		if req.OnAdmitted != nil {
			if err := req.OnAdmitted(""); err != nil {
				return "", err
			}
		}
		return "", nil
	}

	snap, err := e.collect(ctx)
	if err != nil {
		if req.idleJob || e.requireTelemetry {
			return "", fmt.Errorf("scheduler: telemetry unavailable: %w", err)
		}
		e.logger.Debug("telemetry unavailable; skipping VRAM admission", "error", err)
		if req.OnAdmitted != nil {
			if err := req.OnAdmitted(""); err != nil {
				return "", err
			}
		}
		return "", nil
	}
	if req.idleJob {
		if err := idleJobSnapshotError(snap); err != nil {
			return "", err
		}
	}
	if !snap.GPUAvailable || snap.VRAMTotalMB <= 0 {
		if e.requireTelemetry {
			return "", errors.New("scheduler: GPU telemetry unavailable")
		}
		if req.OnAdmitted != nil {
			if err := req.OnAdmitted(""); err != nil {
				return "", err
			}
		}
		return "", nil
	}

	initial, err := resolveTargets(snap, req.GPU)
	if err != nil {
		if req.idleJob {
			return "", fmt.Errorf("scheduler: idle job GPU telemetry unavailable: %w", err)
		}
		return "", fmt.Errorf("%w: %v", ErrInsufficientVRAM, err)
	}
	releaseQueue, err := e.queue.acquire(ctx, []string{initial.key}, req.Priority, req.Warm)
	if err != nil {
		return "", err
	}
	defer releaseQueue()

	var ti targetInfo
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if req.ShouldAbort != nil && req.ShouldAbort() {
			return "", ErrAdmissionAborted
		}
		snap, err = e.collect(ctx)
		if err != nil {
			if req.idleJob || e.requireTelemetry {
				return "", fmt.Errorf("scheduler: telemetry unavailable: %w", err)
			}
			if req.OnAdmitted != nil {
				if err := req.OnAdmitted(""); err != nil {
					return "", err
				}
			}
			return "", nil
		}
		if req.idleJob {
			if err := idleJobSnapshotError(snap); err != nil {
				return "", err
			}
		}
		if !snap.GPUAvailable || snap.VRAMTotalMB <= 0 {
			if e.requireTelemetry {
				return "", errors.New("scheduler: GPU telemetry unavailable")
			}
			if req.OnAdmitted != nil {
				if err := req.OnAdmitted(""); err != nil {
					return "", err
				}
			}
			return "", nil
		}
		need := req.VRAMMB + e.safetyMarginMB

		if isAutoSpec(req.GPU) && len(snap.GPUs) > 1 {
			chosen, ok := e.selectAutoGPU(snap, req, need)
			if !ok {
				ti = targetInfoFromGPUs(snap.GPUs, snap.GPUs)
				return "", e.vramCapacityError(snap, ti, req, need, ti.freeMB)
			}
			ti = targetInfoFromGPUs([]telemetry.GPUDevice{chosen}, snap.GPUs)
		} else {
			ti, err = resolveTargets(snap, req.GPU)
			if err != nil {
				if req.idleJob {
					return "", fmt.Errorf("scheduler: idle job GPU telemetry unavailable: %w", err)
				}
				return "", fmt.Errorf("%w: %v", ErrInsufficientVRAM, err)
			}
		}

		if req.idleJob {
			if req.HostRAMMB > 0 {
				if snap.MemTotalMB <= 0 {
					return "", errors.New("scheduler: idle job host RAM telemetry unavailable")
				}
				if snap.MemAvailableMB < req.HostRAMMB+e.ramBufferMB {
					return "", e.ramCapacityError(req, snap, ti)
				}
			}
		} else if err := e.ensureHostRAM(ctx, req, snap, ti); err != nil {
			return "", err
		}

		leaseReserved := e.reservedMBForLabel(ti.label)
		starting := e.startingVRAMMB(ti, req.ModelID)
		available := ti.freeMB - leaseReserved - starting

		if available >= need {
			if req.OnAdmitted != nil {
				if err := req.OnAdmitted(ti.label); err != nil {
					return "", err
				}
			}
			return ti.label, nil
		}
		if req.idleJob {
			return "", e.vramCapacityError(snap, ti, req, need, available)
		}
		if need > ti.totalMB {
			return "", e.vramCapacityError(snap, ti, req, need, available)
		}

		victim, target, cooldownSkipped := e.pickVictim(snap, req.ModelID, ti, req.Priority)
		if victim == nil {
			if cooldownSkipped || e.hasTransientModels(ti, req.ModelID, req.Priority) {
				if err := e.sleep(ctx); err != nil {
					return "", err
				}
				continue
			}
			return "", e.vramCapacityError(snap, ti, req, need, available)
		}

		beforeFree := ti.freeMB
		spanCtx, span := obs.StartSpan(ctx, "scheduler.evict",
			attribute.String("langfuse.observation.metadata.model", req.ModelID),
			attribute.String("langfuse.observation.metadata.victim", victim.ID),
			attribute.String("langfuse.observation.metadata.target", string(target)),
			attribute.Int64("langfuse.observation.metadata.vram_mb", victim.VRAMRequiredMB),
		)
		err = e.manager.Evict(spanCtx, victim.ID, target)
		span.End()
		if err != nil {
			e.logger.Debug("eviction candidate skipped",
				"victim", victim.ID, "target", target, "error", err)
			if errors.Is(err, manager.ErrBusy) || errors.Is(err, manager.ErrInFlight) ||
				errors.Is(err, manager.ErrNotEvictable) || errors.Is(err, manager.ErrPinned) {
				if err := e.sleep(ctx); err != nil {
					return "", err
				}
				continue
			}
			return "", fmt.Errorf("scheduler: evict %s to %s: %w", victim.ID, target, err)
		}
		e.metrics.IncEviction(victim.ID, string(target))
		e.logger.Info("evicted model for admission",
			"victim", victim.ID, "target", target, "for_model", req.ModelID,
			"gpu", ti.label, "free_vram_mb", ti.freeMB, "need_mb", need)

		// Wait (bounded) until the victim's VRAM actually releases so we do
		// not needlessly evict a second model.
		releaseStep := victim.VRAMRequiredMB / 2
		if remaining := need - beforeFree; remaining > 0 && releaseStep > remaining {
			releaseStep = remaining
		}
		if releaseStep <= 0 {
			releaseStep = 1
		}
		deadline := time.Now().Add(e.evictionReleaseTimeout)
		for {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			snap2, cerr := e.collect(ctx)
			if cerr == nil && snap2.GPUAvailable {
				newFree := freeForTargets(snap2, ti)
				avail2 := newFree - e.reservedMBForLabel(ti.label) - e.startingVRAMMB(ti, req.ModelID)
				if avail2 >= need || newFree-beforeFree >= releaseStep {
					break
				}
			}
			if time.Now().After(deadline) {
				break
			}
			if err := e.sleep(ctx); err != nil {
				return "", err
			}
		}
	}
}

func idleJobSnapshotError(snap telemetry.Snapshot) error {
	if !snap.GPUAvailable || snap.VRAMTotalMB <= 0 {
		return errors.New("scheduler: idle job GPU telemetry unavailable")
	}
	if len(snap.GPUs) == 0 {
		return errors.New("scheduler: idle job requires per-GPU telemetry")
	}
	return nil
}

type targetInfo struct {
	key     string
	label   string
	gpus    []telemetry.GPUDevice
	allGPUs []telemetry.GPUDevice
	totalMB int64
	freeMB  int64
}

func isAutoSpec(spec string) bool {
	trimmed := strings.TrimSpace(spec)
	return trimmed == "" || strings.EqualFold(trimmed, "auto")
}

func resolveTargets(snap telemetry.Snapshot, spec string) (targetInfo, error) {
	if len(snap.GPUs) == 0 {
		return targetInfo{
			key:     "__all__",
			label:   "__all__",
			totalMB: snap.VRAMTotalMB,
			freeMB:  snap.VRAMFreeMB,
		}, nil
	}
	if isAutoSpec(spec) {
		if len(snap.GPUs) == 1 {
			return targetInfoFromGPUs(snap.GPUs, snap.GPUs), nil
		}
		// Multi-GPU auto is serialized globally; a concrete GPU is chosen
		// inside the admission loop from fresh telemetry.
		return targetInfo{
			key:     "__all__",
			label:   "__all__",
			allGPUs: snap.GPUs,
		}, nil
	}
	gpus, err := telemetry.ResolveGPUs(snap.GPUs, spec)
	if err != nil {
		return targetInfo{}, err
	}
	return targetInfoFromGPUs(gpus, snap.GPUs), nil
}

func targetInfoFromGPUs(gpus, all []telemetry.GPUDevice) targetInfo {
	sorted := append([]telemetry.GPUDevice(nil), gpus...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Index < sorted[j].Index })
	var total, free int64
	keys := make([]string, 0, len(sorted))
	labels := make([]string, 0, len(sorted))
	for _, g := range sorted {
		total += g.VRAMTotalMB
		free += g.VRAMFreeMB
		keys = append(keys, "gpu:"+strconv.Itoa(g.Index))
		labels = append(labels, strconv.Itoa(g.Index))
	}
	return targetInfo{
		key:     strings.Join(keys, ","),
		label:   strings.Join(labels, ","),
		gpus:    sorted,
		allGPUs: all,
		totalMB: total,
		freeMB:  free,
	}
}

func freeForTargets(snap telemetry.Snapshot, ti targetInfo) int64 {
	if len(snap.GPUs) == 0 || len(ti.gpus) == 0 {
		return snap.VRAMFreeMB
	}
	want := make(map[int]bool, len(ti.gpus))
	for _, g := range ti.gpus {
		want[g.Index] = true
	}
	var free int64
	for _, g := range snap.GPUs {
		if want[g.Index] {
			free += g.VRAMFreeMB
		}
	}
	return free
}

func modelMatchesTargets(modelGPU string, allGPUs, targetGPUs []telemetry.GPUDevice) bool {
	if len(targetGPUs) == 0 {
		return true
	}
	if isAutoSpec(modelGPU) {
		return true
	}
	if len(allGPUs) == 0 {
		return true
	}
	matched, err := telemetry.ResolveGPUs(allGPUs, modelGPU)
	if err != nil {
		return true
	}
	tset := make(map[int]bool, len(targetGPUs))
	for _, g := range targetGPUs {
		tset[g.Index] = true
	}
	for _, g := range matched {
		if tset[g.Index] {
			return true
		}
	}
	return false
}

func (e *Evictor) selectAutoGPU(snap telemetry.Snapshot, req AdmissionRequest, need int64) (telemetry.GPUDevice, bool) {
	type cand struct {
		gpu         telemetry.GPUDevice
		avail       int64
		reclaimable int64
	}
	var cands []cand
	for _, g := range snap.GPUs {
		if g.VRAMTotalMB < need {
			continue
		}
		tiOne := targetInfoFromGPUs([]telemetry.GPUDevice{g}, snap.GPUs)
		avail := g.VRAMFreeMB - e.reservedMBForLabel(tiOne.label) - e.startingVRAMMB(tiOne, req.ModelID)
		var reclaim int64
		for _, ms := range e.manager.Snapshots() {
			if ms.ID == req.ModelID || ms.Pinned || ms.State != driver.StateActive ||
				ms.InFlight > 0 || ms.Transition != "" || ms.VRAMRequiredMB <= 0 {
				continue
			}
			if modelMatchesTargets(e.modelSpec(ms), snap.GPUs, []telemetry.GPUDevice{g}) {
				reclaim += ms.VRAMRequiredMB
			}
		}
		cands = append(cands, cand{gpu: g, avail: avail, reclaimable: reclaim})
	}
	if len(cands) == 0 {
		return telemetry.GPUDevice{}, false
	}
	// 1. Best fit among GPUs that already have enough free VRAM.
	var fits []cand
	for _, c := range cands {
		if c.avail >= need {
			fits = append(fits, c)
		}
	}
	if len(fits) > 0 {
		sort.SliceStable(fits, func(i, j int) bool {
			if fits[i].gpu.VRAMTotalMB != fits[j].gpu.VRAMTotalMB {
				return fits[i].gpu.VRAMTotalMB < fits[j].gpu.VRAMTotalMB
			}
			return fits[i].gpu.Index < fits[j].gpu.Index
		})
		return fits[0].gpu, true
	}
	// 2. Prefer a GPU that can fit after evicting active models.
	var reclaimable []cand
	for _, c := range cands {
		if c.avail+c.reclaimable >= need {
			reclaimable = append(reclaimable, c)
		}
	}
	pool := reclaimable
	if len(pool) == 0 {
		pool = cands
	}
	sort.SliceStable(pool, func(i, j int) bool {
		ai := pool[i].avail + pool[i].reclaimable
		aj := pool[j].avail + pool[j].reclaimable
		if ai != aj {
			return ai > aj
		}
		if pool[i].gpu.VRAMTotalMB != pool[j].gpu.VRAMTotalMB {
			return pool[i].gpu.VRAMTotalMB < pool[j].gpu.VRAMTotalMB
		}
		return pool[i].gpu.Index < pool[j].gpu.Index
	})
	return pool[0].gpu, true
}

func (e *Evictor) startingVRAMMB(ti targetInfo, excludeModel string) int64 {
	var total int64
	for _, ms := range e.manager.Snapshots() {
		if ms.ID == excludeModel {
			continue
		}
		if ms.State != driver.StateStarting {
			continue
		}
		if !modelMatchesTargets(e.modelSpec(ms), ti.allGPUs, ti.gpus) {
			continue
		}
		total += ms.VRAMRequiredMB
	}
	return total
}

func (e *Evictor) hasTransientModels(ti targetInfo, excludeModel string, pri manager.Priority) bool {
	cooldownBound := e.minActiveDuration > 0 && pri != manager.PriorityInteractive
	for _, ms := range e.manager.Snapshots() {
		if ms.ID == excludeModel {
			continue
		}
		if !modelMatchesTargets(e.modelSpec(ms), ti.allGPUs, ti.gpus) {
			continue
		}
		if ms.Transition != "" {
			return true
		}
		switch ms.State {
		case driver.StateStarting, driver.StateStopping:
			return true
		case driver.StateActive:
			if ms.InFlight > 0 {
				return true
			}
			if cooldownBound && time.Since(ms.StateSince) < e.minActiveDuration {
				return true
			}
		}
	}
	return false
}

func (e *Evictor) ensureHostRAM(ctx context.Context, req AdmissionRequest, snap telemetry.Snapshot, ti targetInfo) error {
	if req.HostRAMMB <= 0 || snap.MemTotalMB <= 0 {
		return nil
	}
	needRAM := req.HostRAMMB + e.ramBufferMB
	if snap.MemAvailableMB >= needRAM {
		return nil
	}
	deadline := time.Now().Add(e.evictionReleaseTimeout)
	for snap.MemAvailableMB < needRAM {
		if err := ctx.Err(); err != nil {
			return err
		}
		if req.ShouldAbort != nil && req.ShouldAbort() {
			return ErrAdmissionAborted
		}
		victim := e.pickSleepingL1Victim(req.ModelID)
		if victim == nil {
			return e.ramCapacityError(req, snap, ti)
		}
		target := driver.StateSleepingL2
		if !e.manager.SupportsState(victim.ID, target) {
			if e.manager.SupportsState(victim.ID, driver.StateUnloaded) {
				target = driver.StateUnloaded
			} else {
				return e.ramCapacityError(req, snap, ti)
			}
		}
		spanCtx, span := obs.StartSpan(ctx, "scheduler.evict",
			attribute.String("langfuse.observation.metadata.model", req.ModelID),
			attribute.String("langfuse.observation.metadata.victim", victim.ID),
			attribute.String("langfuse.observation.metadata.target", string(target)),
			attribute.Int64("langfuse.observation.metadata.vram_mb", victim.VRAMRequiredMB),
		)
		err := e.manager.Evict(spanCtx, victim.ID, target)
		span.End()
		if err != nil {
			if errors.Is(err, manager.ErrBusy) || errors.Is(err, manager.ErrInFlight) ||
				errors.Is(err, manager.ErrNotEvictable) || errors.Is(err, manager.ErrPinned) {
				if time.Now().After(deadline) {
					return e.ramCapacityError(req, snap, ti)
				}
				if err := e.sleep(ctx); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("scheduler: demote %s to %s: %w", victim.ID, target, err)
		}
		e.metrics.IncEviction(victim.ID, string(target))
		e.logger.Info("demoted sleeping model to free host RAM",
			"victim", victim.ID, "target", target, "for_model", req.ModelID)

		if err := e.sleep(ctx); err != nil {
			return err
		}
		snap2, cerr := e.collect(ctx)
		if cerr != nil {
			if e.requireTelemetry {
				return fmt.Errorf("scheduler: telemetry unavailable: %w", cerr)
			}
			return nil
		}
		snap = snap2
		if snap.MemAvailableMB < needRAM && time.Now().After(deadline) {
			return e.ramCapacityError(req, snap, ti)
		}
	}
	return nil
}

func (e *Evictor) pickSleepingL1Victim(excludeModel string) *manager.ModelSnapshot {
	var candidates []manager.ModelSnapshot
	for _, ms := range e.manager.Snapshots() {
		if ms.ID == excludeModel || ms.Pinned || ms.State != driver.StateSleepingL1 {
			continue
		}
		if ms.InFlight > 0 || ms.Transition != "" {
			continue
		}
		if !e.manager.SupportsState(ms.ID, driver.StateSleepingL2) && !e.manager.SupportsState(ms.ID, driver.StateUnloaded) {
			continue
		}
		candidates = append(candidates, ms)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].LastUsed.Equal(candidates[j].LastUsed) {
			return candidates[i].LastUsed.Before(candidates[j].LastUsed)
		}
		return candidates[i].ID < candidates[j].ID
	})
	if len(candidates) == 0 {
		return nil
	}
	return &candidates[0]
}

func (e *Evictor) pickVictim(snap telemetry.Snapshot, excludeModel string, ti targetInfo, pri manager.Priority) (*manager.ModelSnapshot, driver.State, bool) {
	var candidates []manager.ModelSnapshot
	cooldownSkipped := false
	cooldownBound := e.minActiveDuration > 0 && pri != manager.PriorityInteractive
	now := time.Now()
	for _, ms := range e.manager.Snapshots() {
		if ms.ID == excludeModel || ms.Pinned {
			continue
		}
		if ms.State != driver.StateActive {
			continue
		}
		if ms.InFlight > 0 || ms.Transition != "" {
			continue
		}
		if ms.VRAMRequiredMB <= 0 {
			continue
		}
		if !modelMatchesTargets(e.modelSpec(ms), snap.GPUs, ti.gpus) {
			continue
		}
		if cooldownBound && now.Sub(ms.StateSince) < e.minActiveDuration {
			cooldownSkipped = true
			continue
		}
		candidates = append(candidates, ms)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].LastUsed.Equal(candidates[j].LastUsed) {
			return candidates[i].LastUsed.Before(candidates[j].LastUsed)
		}
		return candidates[i].ID < candidates[j].ID
	})
	for i := range candidates {
		v := &candidates[i]
		target, ok := e.chooseRestingTarget(v, snap)
		if !ok {
			continue
		}
		return v, target, cooldownSkipped
	}
	return nil, "", cooldownSkipped
}

// ChooseRestingTarget selects a resting target for the idle sweeper using
// live host MemAvailable so SleepingL1 is never chosen when RAM is insufficient.
func (e *Evictor) ChooseRestingTarget(ctx context.Context, ms manager.ModelSnapshot) (driver.State, bool) {
	snap := telemetry.Snapshot{}
	if e.collector != nil {
		if s, err := e.collect(ctx); err == nil {
			snap = s
		}
	}
	return e.chooseRestingTarget(&ms, snap)
}

// chooseRestingTarget uses Linux MemAvailable (not MemFree) to choose whether
// offloading weights to host RAM (Level 1) is safe; otherwise it selects Level 2
// or Unloaded according to driver capability.
func (e *Evictor) chooseRestingTarget(v *manager.ModelSnapshot, snap telemetry.Snapshot) (driver.State, bool) {
	ramNeeded := v.HostRAMRequiredMB
	if ramNeeded == 0 {
		ramNeeded = v.VRAMRequiredMB
	}
	if e.manager.SupportsState(v.ID, driver.StateSleepingL1) &&
		snap.MemAvailableMB >= ramNeeded+e.ramBufferMB {
		return driver.StateSleepingL1, true
	}
	if e.manager.SupportsState(v.ID, driver.StateSleepingL2) {
		return driver.StateSleepingL2, true
	}
	if e.manager.SupportsState(v.ID, driver.StateUnloaded) {
		return driver.StateUnloaded, true
	}
	return "", false
}

func (e *Evictor) sleep(ctx context.Context) error {
	timer := time.NewTimer(e.pollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
