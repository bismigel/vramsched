// Package app wires configuration, drivers, manager, scheduler, leases, cluster
// registry, telemetry, observability, and the HTTP proxy into a runnable service.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/proxy"
	"github.com/bismigel/vramsched/internal/scheduler"
	"github.com/bismigel/vramsched/internal/telemetry"
)

// ModeState exposes live proxy mode state needed by config.Diff without
// importing the proxy package here. T23 registers the proxy implementation.
type ModeState interface {
	ActiveOption(mode string) string
	Switching(mode string) bool
}

// ReloadResult summarizes an applied config reload.
type ReloadResult struct {
	Reloaded  bool     `json:"reloaded"`
	Added     []string `json:"added"`
	Removed   []string `json:"removed"`
	Updated   []string `json:"updated"`
	Unchanged int      `json:"unchanged"`
}

var (
	// ErrReloadUnavailable is returned when no reload source has been configured.
	ErrReloadUnavailable = errors.New("config reload unavailable")
	// ErrReloadInProgress is returned when another reload is currently running.
	ErrReloadInProgress = errors.New("config reload already in progress")
	// ErrDemoConfig is returned when reload is requested for the in-memory demo config.
	ErrDemoConfig = errors.New("config reload is unavailable for demo configuration")
)

// ErrReloadInvalidConfig reports a read, parse, or validation failure of the
// reloaded config file.
type ErrReloadInvalidConfig struct {
	Msg string
}

func (e *ErrReloadInvalidConfig) Error() string {
	return "invalid reloaded config: " + e.Msg
}

// ErrReloadConflicts reports one or more named conflicts that rejected reload.
type ErrReloadConflicts struct {
	Conflicts []config.Conflict
}

func (e *ErrReloadConflicts) Error() string {
	return fmt.Sprintf("config reload rejected with %d conflict(s)", len(e.Conflicts))
}

// ErrReloadDriver reports a failure while pre-building a driver for an added
// or hard-changed model. No manager state was mutated.
type ErrReloadDriver struct {
	Model string
	Msg   string
}

func (e *ErrReloadDriver) Error() string {
	return fmt.Sprintf("model %q: %s", e.Model, e.Msg)
}

// App is the fully wired scheduler service.
type App struct {
	Config        *config.Config
	Logger        *slog.Logger
	Manager       *manager.Manager
	Evictor       *scheduler.Evictor
	Sweeper       *scheduler.Sweeper
	Leases        *lease.Manager
	Registry      *cluster.Registry
	Collector     telemetry.Collector
	AutoCollector *telemetry.AutoCollector
	Metrics       *obs.Metrics
	Proxy         *proxy.Proxy
	Handler       http.Handler

	cfg atomic.Pointer[config.Config]

	reloadMu        sync.Mutex
	stateMu         sync.RWMutex
	reloadPath      string
	reloadDemo      bool
	reloadSourceSet bool
	modeState       ModeState
	reloadHook      func(newCfg *config.Config, plan *config.Plan) error
}

// Build constructs the application from cfg. If models is nil, cfg.Models is
// used; node agents may pass a node-filtered subset.
func Build(ctx context.Context, cfg *config.Config, logger *slog.Logger, models []config.ModelConfig) (*App, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if models == nil {
		if cfg.Cluster.CentralOnly {
			models = []config.ModelConfig{}
		} else {
			models = cfg.Models
		}
	}
	metrics := obs.NewMetrics()
	cacheTTL := cfg.Telemetry.CacheTTL.Duration()
	if cacheTTL <= 0 {
		cacheTTL = -1 // explicit 0s disables telemetry caching
	}
	autoCollector := telemetry.NewCollector(telemetry.Options{
		GPU:             cfg.Telemetry.GPU,
		NvidiaSMIPath:   cfg.Telemetry.NvidiaSMIPath,
		AMDGPUSysfsRoot: cfg.Telemetry.AMDGPUSysfsRoot,
		MeminfoPath:     cfg.Telemetry.MeminfoPath,
		CacheTTL:        cacheTTL,
	})
	var collector telemetry.Collector = autoCollector

	var mgr *manager.Manager
	modelOpts := make([]manager.ModelOptions, 0, len(models))
	selectors := make(map[string]map[string]string, len(cfg.Models))
	vrms := make(map[string]int64, len(cfg.Models))
	aliases := make(map[string]string)
	upstreams := make(map[string]string)
	gpus := make(map[string]string, len(cfg.Models))
	pins := make(map[string]bool, len(cfg.Models))
	apiKeys := make(map[string]string)
	defaultParams := make(map[string]map[string]any)
	for _, mc := range cfg.Models {
		selectors[mc.Name] = cloneMap(mc.NodeSelector)
		vrms[mc.Name] = mc.VramMB
		gpus[mc.Name] = mc.GPU
		pins[mc.Name] = mc.Pinned
		if mc.APIKeyEnv != "" {
			if key := readTokenEnv(mc.APIKeyEnv); key != "" {
				apiKeys[mc.Name] = key
			}
		}
		if len(mc.DefaultParams) > 0 {
			defaultParams[mc.Name] = cloneAnyMap(mc.DefaultParams)
		}
		for _, alias := range mc.Aliases {
			alias = strings.TrimSpace(alias)
			if alias != "" {
				aliases[alias] = mc.Name
			}
		}
		if mc.UpstreamModel != "" {
			upstreams[mc.Name] = mc.UpstreamModel
		}
	}
	cancelOrphan := cfg.Scheduler.CancelOrphanWakesEnabled()
	for _, mc := range models {
		drv, err := buildDriver(mc, logger, func(err error) {
			if mgr != nil {
				mgr.HandleUnexpectedExit(mc.Name, err)
			}
		})
		if err != nil {
			cleanupDrivers(modelOpts, logger)
			return nil, fmt.Errorf("model %q: %w", mc.Name, err)
		}
		modelOpts = append(modelOpts, manager.ModelOptions{
			Driver:            drv,
			IdleTTL:           mc.IdleTTL.Duration(),
			SleepL2TTL:        mc.SleepL2TTL.Duration(),
			StartupTimeout:    mc.StartupTimeout.Duration(),
			NodeSelector:      cloneMap(mc.NodeSelector),
			GPU:               mc.GPU,
			MaxQueueDepth:     cfg.Scheduler.MaxQueueDepth,
			CancelOrphanWakes: &cancelOrphan,
			Warmup:            buildWarmupFunc(mc, apiKeys[mc.Name]),
		})
	}
	var err error
	mgr, err = manager.NewManager(manager.ManagerOptions{
		Models:                   modelOpts,
		Metrics:                  metrics,
		Logger:                   logger,
		DefaultMaxQueueDepth:     cfg.Scheduler.MaxQueueDepth,
		DefaultCancelOrphanWakes: &cancelOrphan,
	})
	if err != nil {
		cleanupDrivers(modelOpts, logger)
		return nil, err
	}

	evictor := scheduler.NewEvictor(mgr, scheduler.EvictorOptions{
		Collector:              collector,
		PollInterval:           cfg.Scheduler.EvictionPollInterval.Duration(),
		EvictionReleaseTimeout: cfg.Scheduler.EvictionReleaseTimeout.Duration(),
		SafetyMarginMB:         cfg.Scheduler.SafetyMarginMB,
		RAMBufferMB:            cfg.Scheduler.RAMBufferMB,
		MinActiveDuration:      cfg.Scheduler.MinActiveDuration.Duration(),
		RequireTelemetry:       cfg.Telemetry.RequireTelemetry,
		Metrics:                metrics,
		Logger:                 logger,
	})
	evictor.SetModelGPUResolver(mgr.ModelGPU)
	mgr.SetAdmitter(evictor)
	mgr.SetRestingTargetSelector(evictor.ChooseRestingTarget)

	leases := lease.NewManager(evictor, cfg.Scheduler.DefaultLeaseTTL.Duration(), cfg.Scheduler.MaxLeaseTTL.Duration())
	evictor.SetLeaseReserve(leases.ReservedVRAMMB)
	evictor.SetLeaseReserveByGPU(leases.ReservedVRAMMBForGPU)
	evictor.SetLeaseBlockersByGPU(func(gpu string) []scheduler.Blocker {
		active := leases.ActiveByGPU(gpu)
		out := make([]scheduler.Blocker, 0, len(active))
		for _, l := range active {
			out = append(out, scheduler.Blocker{
				Kind:   "lease",
				ID:     l.ID,
				Owner:  l.Holder,
				VRAMMB: l.VRAMMB,
				State:  "held",
			})
		}
		return out
	})

	registry := cluster.NewRegistry(cfg.Cluster.NodeTTL.Duration())
	sweeper := scheduler.NewSweeper(mgr, cfg.Scheduler.SweepInterval.Duration(), logger)

	modeNames := make([]string, 0, len(cfg.Modes))
	for name := range cfg.Modes {
		modeNames = append(modeNames, name)
	}
	sort.Strings(modeNames)
	modeDefs := make([]proxy.ModeDef, 0, len(modeNames))
	for _, name := range modeNames {
		mc := cfg.Modes[name]
		alias := strings.TrimSpace(mc.Alias)
		if alias == "" {
			alias = name
		}
		modeDefs = append(modeDefs, proxy.ModeDef{
			Name:     name,
			Alias:    alias,
			Default:  mc.Default,
			Options:  cloneMap(mc.Options),
			KeepWarm: mc.KeepWarmEnabled(),
			AutoWake: mc.AutoWakeEnabled(),
		})
	}

	p := proxy.New(proxy.Options{
		Manager:               mgr,
		Leases:                leases,
		Registry:              registry,
		Telemetry:             collector,
		Metrics:               metrics,
		Logger:                logger,
		ModelSelector:         selectors,
		ModelVRAM:             vrms,
		ModelAliases:          aliases,
		ModelUpstream:         upstreams,
		ModelGPU:              gpus,
		ModelPinned:           pins,
		ModelAPIKey:           apiKeys,
		ModelDefaultParams:    defaultParams,
		Modes:                 modeDefs,
		Routes:                cfg.Routes,
		ModeStateFile:         cfg.Scheduler.ModeStateFile,
		SafetyMarginMB:        cfg.Scheduler.SafetyMarginMB,
		MaxJSONBodyBytes:      cfg.Server.MaxJSONBodyMB << 20,
		MaxMultipartBodyBytes: cfg.Server.MaxMultipartBodyMB << 20,
		MaxQueueDepth:         cfg.Scheduler.MaxQueueDepth,
		CentralOnly:           cfg.Cluster.CentralOnly,
		Auth: proxy.AuthOptions{
			APIKeys:      readAPIKeysEnv(cfg.Server.Auth.APIKeysEnv),
			AdminToken:   readTokenEnv(cfg.Server.Auth.AdminTokenEnv),
			ClusterToken: readTokenEnv(cfg.Cluster.AuthTokenEnv),
		},
		MetricsPath:            cfg.Observability.MetricsPath,
		SSEKeepaliveInterval:   cfg.Server.SSEKeepaliveInterval.Duration(),
		Demo:                   cfg.Demo,
		HideInactiveModeModels: cfg.Server.HideInactiveModeModels,
	})
	mgr.SetIdleExempt(p.IsModelIdleExempt)
	_ = ctx

	metrics.SetSnapshotSource(func() obs.SnapshotSources {
		var src obs.SnapshotSources
		for _, s := range mgr.Snapshots() {
			src.Models = append(src.Models, obs.ModelMetrics{
				Model: s.ID, State: string(s.State), InFlight: s.InFlight, Queued: s.Queued,
			})
		}
		src.ActiveLeases = leases.Count()
		src.ReservedVRAMMB = leases.ReservedVRAMMB()
		if collector != nil {
			tctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			snap, collectErr := collector.Collect(tctx)
			cancel()
			if collectErr == nil {
				src.RAMAvailableMB = snap.MemAvailableMB
				if snap.GPUAvailable {
					if len(snap.GPUs) > 0 {
						for _, g := range snap.GPUs {
							vendor := g.Vendor
							if vendor == "" {
								vendor = snap.GPUVendor
							}
							src.GPUs = append(src.GPUs, obs.GPUMetrics{
								GPU: strconv.Itoa(g.Index), Vendor: vendor,
								TotalMB: g.VRAMTotalMB, UsedMB: g.VRAMUsedMB, FreeMB: g.VRAMFreeMB,
							})
						}
					} else {
						src.GPUs = append(src.GPUs, obs.GPUMetrics{
							GPU: "all", Vendor: snap.GPUVendor,
							TotalMB: snap.VRAMTotalMB, UsedMB: snap.VRAMUsedMB, FreeMB: snap.VRAMFreeMB,
						})
					}
				}
			}
		}
		return src
	})

	a := &App{
		Config:        cfg,
		Logger:        logger,
		Manager:       mgr,
		Evictor:       evictor,
		Sweeper:       sweeper,
		Leases:        leases,
		Registry:      registry,
		Collector:     collector,
		AutoCollector: autoCollector,
		Metrics:       metrics,
		Proxy:         p,
		Handler:       p.Handler(),
	}
	a.cfg.Store(cfg)
	a.SetModeState(p)
	a.SetReloadHook(p.ApplyConfig)
	p.SetReloader(proxy.ReloaderFunc(func(ctx context.Context) (*proxy.ReloadResult, error) {
		res, err := a.Reload(ctx)
		if err == nil {
			if res == nil {
				return &proxy.ReloadResult{Reloaded: true}, nil
			}
			return &proxy.ReloadResult{
				Reloaded:  res.Reloaded,
				Added:     res.Added,
				Removed:   res.Removed,
				Updated:   res.Updated,
				Unchanged: res.Unchanged,
			}, nil
		}
		re := &proxy.ReloadError{Status: http.StatusConflict, Code: "reload_conflict", Message: "config reload rejected"}
		var invalid *ErrReloadInvalidConfig
		var conflicts *ErrReloadConflicts
		var drv *ErrReloadDriver
		switch {
		case errors.Is(err, ErrReloadInProgress):
			re.Code = "reload_in_progress"
		case errors.Is(err, ErrDemoConfig):
			re.Code = "demo_config"
		case errors.Is(err, ErrReloadUnavailable):
			re.Code = "reload_unavailable"
		case errors.As(err, &invalid):
			re.Code = "reload_invalid_config"
			re.Message = "config reload rejected: " + err.Error()
		case errors.As(err, &conflicts):
			re.Code = "reload_conflict"
			re.Details = map[string]any{"conflicts": conflicts.Conflicts}
		case errors.As(err, &drv):
			re.Code = "reload_driver_error"
			re.Message = "config reload rejected: " + err.Error()
		}
		return nil, re
	}))
	return a, nil
}

// CurrentConfig returns the most recently applied configuration.
func (a *App) CurrentConfig() *config.Config {
	if cfg := a.cfg.Load(); cfg != nil {
		return cfg
	}
	return a.Config
}

// SetReloadSource configures the startup config path that Reload re-reads.
// demo marks the in-memory demo configuration, which cannot be reloaded.
func (a *App) SetReloadSource(path string, demo bool) {
	a.stateMu.Lock()
	a.reloadPath = path
	a.reloadDemo = demo
	a.reloadSourceSet = true
	a.stateMu.Unlock()
}

// SetModeState registers the live mode accessors used by config.Diff.
func (a *App) SetModeState(ms ModeState) {
	a.stateMu.Lock()
	a.modeState = ms
	a.stateMu.Unlock()
}

// SetReloadHook registers the post-manager apply hook (proxy map swap and
// mode reconcile in T23). The hook must be infallible by construction: it is
// invoked after the manager has already applied the plan and should only swap
// atomic pointers/maps. A returned error is reported as a reload conflict.
func (a *App) SetReloadHook(fn func(newCfg *config.Config, plan *config.Plan) error) {
	a.stateMu.Lock()
	a.reloadHook = fn
	a.stateMu.Unlock()
}

// Reload reads the configured startup file, diffs it against the live config,
// pre-builds new drivers, and applies the plan atomically to the manager before
// invoking the registered proxy apply hook.
func (a *App) Reload(ctx context.Context) (*ReloadResult, error) {
	if !a.reloadMu.TryLock() {
		return nil, ErrReloadInProgress
	}
	defer a.reloadMu.Unlock()

	a.stateMu.RLock()
	sourceSet := a.reloadSourceSet
	path := a.reloadPath
	demo := a.reloadDemo
	modeState := a.modeState
	hook := a.reloadHook
	a.stateMu.RUnlock()

	if !sourceSet {
		return nil, ErrReloadUnavailable
	}
	if demo {
		return nil, ErrDemoConfig
	}

	newCfg, err := config.Load(path)
	if err != nil {
		return nil, &ErrReloadInvalidConfig{Msg: err.Error()}
	}
	oldCfg := a.CurrentConfig()
	if oldCfg == nil {
		return nil, &ErrReloadInvalidConfig{Msg: "no active configuration"}
	}

	live := func(modelID string) (string, int64, int, bool) {
		snap, ok := a.Manager.ModelSnapshot(modelID)
		if !ok {
			return "", 0, 0, false
		}
		return string(snap.State), snap.InFlight, snap.Queued, true
	}
	activeOption := func(mode string) string {
		if modeState == nil {
			return ""
		}
		return modeState.ActiveOption(mode)
	}
	switching := func(mode string) bool {
		if modeState == nil {
			return false
		}
		return modeState.Switching(mode)
	}

	plan, conflicts := config.Diff(oldCfg, newCfg, live, activeOption, switching)
	if len(conflicts) > 0 {
		return nil, &ErrReloadConflicts{Conflicts: conflicts}
	}

	built := make(map[string]driver.EngineDriver)
	builtOrder := make([]driver.EngineDriver, 0, len(plan.Added)+len(plan.Updated))
	buildOne := func(mc *config.ModelConfig) error {
		drv, err := buildDriverFor(*mc, a.Manager)
		if err != nil {
			return err
		}
		built[mc.Name] = drv
		builtOrder = append(builtOrder, drv)
		return nil
	}
	for i := range plan.Added {
		mc := plan.Added[i].New
		if err := buildOne(mc); err != nil {
			closeBuiltDrivers(a.Logger, builtOrder)
			return nil, &ErrReloadDriver{Model: mc.Name, Msg: err.Error()}
		}
	}
	for i := range plan.Updated {
		if plan.Updated[i].Kind != "hard" {
			continue
		}
		mc := plan.Updated[i].New
		if err := buildOne(mc); err != nil {
			closeBuiltDrivers(a.Logger, builtOrder)
			return nil, &ErrReloadDriver{Model: mc.Name, Msg: err.Error()}
		}
	}

	if err := a.Manager.ApplyReload(plan, built); err != nil {
		closeBuiltDrivers(a.Logger, builtOrder)
		var stateErr *manager.ReloadStateError
		if errors.As(err, &stateErr) {
			return nil, &ErrReloadConflicts{Conflicts: []config.Conflict{{
				Subject: stateErr.ModelID,
				Field:   stateErr.Field,
				Reason:  stateErr.Reason,
				State:   stateErr.State,
			}}}
		}
		return nil, &ErrReloadInvalidConfig{Msg: err.Error()}
	}

	if hook != nil {
		if err := hook(newCfg, plan); err != nil {
			return nil, &ErrReloadConflicts{Conflicts: []config.Conflict{{
				Subject: "reload",
				Reason:  err.Error(),
			}}}
		}
	}

	a.cfg.Store(newCfg)
	a.Config = newCfg

	result := &ReloadResult{
		Reloaded:  true,
		Added:     make([]string, 0, len(plan.Added)),
		Removed:   make([]string, 0, len(plan.Removed)),
		Updated:   make([]string, 0, len(plan.Updated)),
		Unchanged: plan.Unchanged,
	}
	for _, ch := range plan.Added {
		result.Added = append(result.Added, ch.ID)
	}
	for _, ch := range plan.Removed {
		result.Removed = append(result.Removed, ch.ID)
	}
	for _, ch := range plan.Updated {
		result.Updated = append(result.Updated, ch.ID)
	}
	_ = ctx
	return result, nil
}

func closeBuiltDrivers(logger *slog.Logger, drivers []driver.EngineDriver) {
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, drv := range drivers {
		if drv == nil {
			continue
		}
		closer, ok := drv.(interface{ Close(context.Context) error })
		if !ok {
			continue
		}
		if err := closer.Close(ctx); err != nil {
			logger.Warn("pre-built driver close failed", "model", drv.ID(), "error", err)
		}
	}
}

// Start launches background sweepers until ctx is cancelled.
func (a *App) Start(ctx context.Context) {
	cfg := a.CurrentConfig()
	go a.Sweeper.Run(ctx)
	go a.Leases.RunSweeper(ctx, cfg.Scheduler.LeaseSweepInterval.Duration(), func(l lease.Lease) {
		a.Logger.Info("lease expired", "lease_id", l.ID, "holder", l.Holder, "vram_mb", l.VRAMMB)
	})
	go a.Registry.RunPruner(ctx, cfg.Cluster.HeartbeatInterval.Duration(), func(ids []string) {
		a.Logger.Info("pruned stale nodes", "nodes", ids)
	})
	go a.Proxy.AutoWakeModes(ctx)
}

// Close releases drivers and background resources.
func (a *App) Close(ctx context.Context) error {
	return a.Manager.Close(ctx)
}

func readAPIKeysEnv(envName string) []string {
	if strings.TrimSpace(envName) == "" {
		return nil
	}
	raw := os.Getenv(envName)
	if raw == "" {
		return nil
	}
	fields := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '\n' || r == ' ' || r == '\t'
	})
	var keys []string
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f != "" {
			keys = append(keys, f)
		}
	}
	return keys
}

func readTokenEnv(envName string) string {
	if strings.TrimSpace(envName) == "" {
		return ""
	}
	return strings.TrimSpace(os.Getenv(envName))
}

// buildDriverFor builds one driver for reload pre-flight and wires process
// exits to the live manager. Build keeps its late-bound closure because the
// manager does not exist until all initial drivers are constructed.
func buildDriverFor(mc config.ModelConfig, mgr *manager.Manager) (driver.EngineDriver, error) {
	return buildDriver(mc, slog.Default(), func(err error) {
		if mgr != nil {
			mgr.HandleUnexpectedExit(mc.Name, err)
		}
	})
}

func buildDriver(mc config.ModelConfig, logger *slog.Logger, onProcessExit func(error)) (driver.EngineDriver, error) {
	switch mc.Engine {
	case config.EngineMock:
		return driver.NewMockDriver(mc.Name, driver.MockOptions{
			WakeDelay:         mc.Mock.WakeDelay.Duration(),
			SleepDelay:        mc.Mock.SleepDelay.Duration(),
			StreamTokenDelay:  mc.Mock.StreamTokenDelay.Duration(),
			VRAMRequiredMB:    mc.VramMB,
			HostRAMRequiredMB: mc.HostRAMMB,
		})
	case config.EngineVLLMSleep:
		reload := mc.ReloadOnUnknownSleepEnabled()
		return driver.NewSleepHTTPDriver(driver.SleepHTTPOptions{
			ID:                   mc.Name,
			Endpoint:             mc.Endpoint,
			VRAMRequiredMB:       mc.VramMB,
			HostRAMRequiredMB:    mc.HostRAMMB,
			HealthPath:           mc.HealthPath,
			ReloadOnUnknownSleep: &reload,
		})
	case config.EngineProcess:
		return driver.NewProcessDriver(driver.ProcessOptions{
			ID:                mc.Name,
			Command:           mc.Command,
			Env:               mc.Env,
			VRAMRequiredMB:    mc.VramMB,
			HostRAMRequiredMB: mc.HostRAMMB,
			StartupTimeout:    mc.StartupTimeout.Duration(),
			ShutdownTimeout:   mc.ShutdownTimeout.Duration(),
			HealthPath:        mc.HealthPath,
			LogWriter:         driver.NewSlogLineWriter(logger, mc.Name),
			OnExit:            onProcessExit,
		})
	case config.EnginePinned:
		return driver.NewPinnedDriver(driver.PinnedOptions{
			ID:                mc.Name,
			Endpoint:          mc.Endpoint,
			VRAMRequiredMB:    mc.VramMB,
			HostRAMRequiredMB: mc.HostRAMMB,
		})
	case config.EngineK8sPod:
		kp := mc.K8sPod
		if kp == nil {
			return nil, fmt.Errorf("k8s_pod configuration missing")
		}
		mounts := make([]driver.K8sVolumeMount, 0, len(kp.VolumeMounts))
		for _, vm := range kp.VolumeMounts {
			mounts = append(mounts, driver.K8sVolumeMount{
				Name: vm.Name, PVCName: vm.PVCName, HostPath: vm.HostPath, EmptyDir: vm.EmptyDir,
				MountPath: vm.MountPath, ReadOnly: vm.ReadOnly,
			})
		}
		gpuEnvValue := kp.GPUEnvValue
		if gpuEnvValue == "" && mc.GPU != "" && !strings.EqualFold(strings.TrimSpace(mc.GPU), "auto") {
			g := strings.TrimSpace(mc.GPU)
			if strings.HasPrefix(strings.ToLower(g), "name:") {
				g = strings.TrimSpace(g[len("name:"):])
			}
			gpuEnvValue = g
		}
		var requests, limits map[string]string
		if kp.Resources != nil {
			requests = cloneMap(kp.Resources.Requests)
			limits = cloneMap(kp.Resources.Limits)
		}
		resourceClaims := make([]driver.K8sResourceClaim, 0, len(kp.ResourceClaims))
		for _, rc := range kp.ResourceClaims {
			resourceClaims = append(resourceClaims, driver.K8sResourceClaim{
				Name: rc.Name, ResourceClaimName: rc.ResourceClaimName,
				ResourceClaimTemplateName: rc.ResourceClaimTemplateName,
			})
		}
		return driver.NewK8sPodDriver(driver.K8sPodOptions{
			ID:                mc.Name,
			Namespace:         kp.Namespace,
			PodName:           kp.PodNamePrefix,
			Image:             kp.Image,
			ImagePullPolicy:   kp.ImagePullPolicy,
			Command:           kp.Command,
			Args:              kp.Args,
			Env:               kp.Env,
			ContainerPort:     kp.ContainerPort,
			RuntimeClass:      kp.RuntimeClass,
			NodeName:          kp.NodeName,
			PriorityClassName: kp.PriorityClassName,
			ServiceAccount:    kp.ServiceAccount,
			Kubeconfig:        kp.Kubeconfig,
			Labels:            kp.Labels,
			VolumeMounts:      mounts,
			Requests:          requests,
			Limits:            limits,
			ResourceClaims:    resourceClaims,
			AdoptRunning:      kp.AdoptRunningEnabled(),
			GPUEnvVar:         kp.GPUEnvVar,
			GPUEnvValue:       gpuEnvValue,
			VRAMRequiredMB:    mc.VramMB,
			HostRAMRequiredMB: mc.HostRAMMB,
			StartupTimeout:    mc.StartupTimeout.Duration(),
			ShutdownTimeout:   mc.ShutdownTimeout.Duration(),
			HealthPath:        mc.HealthPath,
		})
	default:
		return nil, fmt.Errorf("unsupported engine %q", mc.Engine)
	}
}

func cleanupDrivers(opts []manager.ModelOptions, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, mo := range opts {
		if closer, ok := mo.Driver.(interface{ Close(context.Context) error }); ok {
			if err := closer.Close(ctx); err != nil {
				logger.Warn("driver close failed", "model", mo.Driver.ID(), "error", err)
			}
		}
	}
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneAnyMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func buildWarmupFunc(mc config.ModelConfig, apiKey string) manager.WarmupFunc {
	if mc.Warmup == nil {
		return nil
	}
	method := strings.ToUpper(strings.TrimSpace(mc.Warmup.Method))
	path := mc.Warmup.Path
	body := mc.Warmup.Body
	timeout := mc.Warmup.Timeout.Duration()
	return func(parent context.Context, endpoint string) error {
		ctx, cancel := context.WithTimeout(parent, timeout)
		defer cancel()
		target := strings.TrimRight(endpoint, "/") + path
		var reader io.Reader
		if body != "" {
			reader = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, reader)
		if err != nil {
			return err
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+apiKey)
		}
		client := &http.Client{Timeout: timeout}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("warmup %s %s returned HTTP %d", method, path, resp.StatusCode)
		}
		return nil
	}
}
