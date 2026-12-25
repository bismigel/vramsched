// Package telemetry collects live GPU VRAM and host RAM measurements.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// ErrNoGPU indicates no supported GPU telemetry source was found.
var ErrNoGPU = errors.New("telemetry: no GPU telemetry available")

// GPUDevice is one physical GPU's live memory measurement.
type GPUDevice struct {
	Index       int    `json:"index"`
	UUID        string `json:"uuid,omitempty"`
	Name        string `json:"name,omitempty"`
	Vendor      string `json:"vendor"`
	VRAMTotalMB int64  `json:"vram_total_mb"`
	VRAMUsedMB  int64  `json:"vram_used_mb"`
	VRAMFreeMB  int64  `json:"vram_free_mb"`
}

// Snapshot is one live memory measurement. Aggregate VRAM fields are the sum
// across GPUs; per-device measurements live in GPUs.
type Snapshot struct {
	GPUVendor      string      `json:"gpu_vendor"`
	GPUAvailable   bool        `json:"gpu_available"`
	VRAMTotalMB    int64       `json:"vram_total_mb"`
	VRAMUsedMB     int64       `json:"vram_used_mb"`
	VRAMFreeMB     int64       `json:"vram_free_mb"`
	GPUs           []GPUDevice `json:"gpus,omitempty"`
	MemTotalMB     int64       `json:"mem_total_mb"`
	MemAvailableMB int64       `json:"mem_available_mb"`
	CollectedAt    time.Time   `json:"collected_at"`
}

// Clone returns a deep copy of the snapshot.
func (s Snapshot) Clone() Snapshot {
	out := s
	if len(s.GPUs) > 0 {
		out.GPUs = append([]GPUDevice(nil), s.GPUs...)
	}
	return out
}

// Collector returns a live memory snapshot.
type Collector interface {
	Collect(ctx context.Context) (Snapshot, error)
}

// FreshCollector is an optional interface for collectors that support bypassing
// their short TTL cache after an eviction or explicit status refresh.
type FreshCollector interface {
	Collector
	CollectFresh(ctx context.Context) (Snapshot, error)
}

// CommandRunner runs an external command and returns stdout.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

// ExecRunner runs the command with exec.CommandContext and captures stdout.
func ExecRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Options configures the auto-selecting collector.
type Options struct {
	// GPU is auto, nvidia, amd, or none.
	GPU             string
	NvidiaSMIPath   string
	AMDGPUSysfsRoot string
	MeminfoPath     string
	Runner          CommandRunner
	// CacheTTL coalesces repeated Collect calls. Zero selects the default
	// 250ms; a negative value disables caching.
	CacheTTL time.Duration
}

// AutoCollector combines GPU vendor selection with host RAM collection.
type AutoCollector struct {
	gpu       string
	nvidia    *NvidiaCollector
	amd       *AMDCollector
	ram       *RAMCollector
	lookPath  func(string) (string, error)
	nvidiaSMI string
	cacheTTL  time.Duration

	cacheMu   sync.Mutex
	cached    *Snapshot
	cachedAt  time.Time
	inflight  bool
	waiters   []chan struct{}
	lastError error
}

// NewCollector builds a collector from config options.
func NewCollector(opts Options) *AutoCollector {
	if opts.GPU == "" {
		opts.GPU = "auto"
	}
	if opts.NvidiaSMIPath == "" {
		opts.NvidiaSMIPath = "nvidia-smi"
	}
	if opts.AMDGPUSysfsRoot == "" {
		opts.AMDGPUSysfsRoot = "/sys/class/drm"
	}
	if opts.MeminfoPath == "" {
		opts.MeminfoPath = "/proc/meminfo"
	}
	runner := opts.Runner
	if runner == nil {
		runner = ExecRunner
	}
	cacheTTL := opts.CacheTTL
	if cacheTTL == 0 {
		cacheTTL = 250 * time.Millisecond
	}
	return &AutoCollector{
		gpu: opts.GPU,
		nvidia: &NvidiaCollector{
			Command: opts.NvidiaSMIPath,
			Runner:  runner,
		},
		amd: &AMDCollector{
			SysfsRoot: opts.AMDGPUSysfsRoot,
			Command:   "amd-smi",
			Runner:    runner,
		},
		ram:       &RAMCollector{Path: opts.MeminfoPath},
		lookPath:  exec.LookPath,
		nvidiaSMI: opts.NvidiaSMIPath,
		cacheTTL:  cacheTTL,
	}
}

// Collect returns live GPU + host RAM data, using a short TTL cache with
// singleflight coalescing across concurrent callers.
func (c *AutoCollector) Collect(ctx context.Context) (Snapshot, error) {
	if c.cacheTTL < 0 {
		return c.collectFresh(ctx)
	}
	c.cacheMu.Lock()
	if c.cached != nil && time.Since(c.cachedAt) < c.cacheTTL {
		snap := c.cached.Clone()
		c.cacheMu.Unlock()
		return snap, nil
	}
	if c.inflight {
		ch := make(chan struct{})
		c.waiters = append(c.waiters, ch)
		c.cacheMu.Unlock()
		select {
		case <-ch:
			c.cacheMu.Lock()
			cached := c.cached
			lastErr := c.lastError
			c.cacheMu.Unlock()
			if cached != nil {
				return cached.Clone(), nil
			}
			return Snapshot{}, lastErr
		case <-ctx.Done():
			return Snapshot{}, ctx.Err()
		}
	}
	c.inflight = true
	c.cacheMu.Unlock()

	snap, err := c.collectFresh(ctx)

	c.cacheMu.Lock()
	c.inflight = false
	c.lastError = err
	if err == nil {
		clone := snap.Clone()
		c.cached = &clone
		c.cachedAt = time.Now()
	}
	waiters := c.waiters
	c.waiters = nil
	c.cacheMu.Unlock()
	for _, ch := range waiters {
		close(ch)
	}
	return snap, err
}

// CollectFresh always performs a fresh collection and updates the cache.
func (c *AutoCollector) CollectFresh(ctx context.Context) (Snapshot, error) {
	snap, err := c.collectFresh(ctx)
	c.cacheMu.Lock()
	if err == nil {
		clone := snap.Clone()
		c.cached = &clone
		c.cachedAt = time.Now()
	}
	c.lastError = err
	c.cacheMu.Unlock()
	return snap, err
}

func (c *AutoCollector) collectFresh(ctx context.Context) (Snapshot, error) {
	ram, err := c.ram.Read(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	snap := Snapshot{
		GPUVendor:      "cpu",
		GPUAvailable:   false,
		MemTotalMB:     ram.TotalMB,
		MemAvailableMB: ram.AvailableMB,
		CollectedAt:    time.Now().UTC(),
	}

	switch c.gpu {
	case "none":
		return snap, nil
	case "nvidia":
		ns, err := c.nvidia.Collect(ctx)
		if err != nil {
			return Snapshot{}, err
		}
		return mergeGPU(snap, ns), nil
	case "amd":
		as, err := c.amd.Collect(ctx)
		if err != nil {
			return Snapshot{}, err
		}
		return mergeGPU(snap, as), nil
	case "auto":
		var nv, am *Snapshot
		if ns, err := c.nvidia.Collect(ctx); err == nil && ns.GPUAvailable {
			nv = &ns
		}
		if as, err := c.amd.Collect(ctx); err == nil && as.GPUAvailable {
			am = &as
		}
		switch {
		case nv != nil && am != nil:
			combined := *nv
			combined.GPUVendor = "mixed"
			combined.GPUAvailable = true
			combined.GPUs = make([]GPUDevice, 0, len(nv.GPUs)+len(am.GPUs))
			for _, g := range nv.GPUs {
				combined.GPUs = append(combined.GPUs, g)
			}
			for _, g := range am.GPUs {
				combined.GPUs = append(combined.GPUs, g)
			}
			for i := range combined.GPUs {
				combined.GPUs[i].Index = i
			}
			combined.VRAMTotalMB = 0
			combined.VRAMUsedMB = 0
			combined.VRAMFreeMB = 0
			for _, g := range combined.GPUs {
				combined.VRAMTotalMB += g.VRAMTotalMB
				combined.VRAMUsedMB += g.VRAMUsedMB
				combined.VRAMFreeMB += g.VRAMFreeMB
			}
			return mergeGPU(snap, combined), nil
		case nv != nil:
			return mergeGPU(snap, *nv), nil
		case am != nil:
			return mergeGPU(snap, *am), nil
		default:
			return snap, nil
		}
	default:
		return Snapshot{}, errors.New("telemetry: unknown gpu mode " + c.gpu)
	}
}

// Vendor returns the configured GPU mode without probing hardware.
func (c *AutoCollector) ConfiguredGPU() string { return c.gpu }

func mergeGPU(base, gpu Snapshot) Snapshot {
	base.GPUVendor = gpu.GPUVendor
	base.GPUAvailable = gpu.GPUAvailable
	base.VRAMTotalMB = gpu.VRAMTotalMB
	base.VRAMUsedMB = gpu.VRAMUsedMB
	base.VRAMFreeMB = gpu.VRAMFreeMB
	if len(gpu.GPUs) > 0 {
		base.GPUs = append([]GPUDevice(nil), gpu.GPUs...)
	}
	return base
}

// NvidiaExecutableAvailable reports whether nvidia-smi can be found.
func (c *AutoCollector) NvidiaExecutableAvailable() bool {
	if c.nvidiaSMI == "" {
		return false
	}
	if _, err := os.Stat(c.nvidiaSMI); err == nil {
		return true
	}
	_, err := c.lookPath(c.nvidiaSMI)
	return err == nil
}

// ResolveGPUs selects GPUs matching spec:
//   - "" or "auto": all GPUs
//   - "name:<substring>": case-insensitive substring match on GPUDevice.Name
//   - comma-separated numeric indices ("0" or "0,1"): exact Index matches
//   - otherwise exact case-insensitive UUID match
func ResolveGPUs(gpus []GPUDevice, spec string) ([]GPUDevice, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" || strings.EqualFold(trimmed, "auto") {
		out := make([]GPUDevice, len(gpus))
		copy(out, gpus)
		return out, nil
	}
	if strings.HasPrefix(strings.ToLower(trimmed), "name:") {
		needle := strings.TrimSpace(trimmed[len("name:"):])
		if needle == "" {
			return nil, errors.New("telemetry: empty gpu name selector")
		}
		var out []GPUDevice
		for _, g := range gpus {
			if strings.Contains(strings.ToLower(g.Name), strings.ToLower(needle)) {
				out = append(out, g)
			}
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("telemetry: no GPU matches name %q", needle)
		}
		return out, nil
	}

	parts := strings.Split(trimmed, ",")
	allNumeric := true
	for _, p := range parts {
		if _, err := parseNonNegativeInt(strings.TrimSpace(p)); err != nil {
			allNumeric = false
			break
		}
	}
	if allNumeric {
		seen := make(map[int]bool, len(parts))
		out := make([]GPUDevice, 0, len(parts))
		for _, p := range parts {
			idx, _ := parseNonNegativeInt(strings.TrimSpace(p))
			if seen[idx] {
				return nil, fmt.Errorf("telemetry: duplicate GPU index %d", idx)
			}
			seen[idx] = true
			found := false
			for _, g := range gpus {
				if g.Index == idx {
					out = append(out, g)
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("telemetry: GPU index %d not found", idx)
			}
		}
		return out, nil
	}

	for _, g := range gpus {
		if strings.EqualFold(g.UUID, trimmed) {
			return []GPUDevice{g}, nil
		}
	}
	return nil, fmt.Errorf("telemetry: GPU %q not found", trimmed)
}

func parseNonNegativeInt(s string) (int, error) {
	if s == "" {
		return 0, errors.New("empty")
	}
	n := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0, errors.New("not a non-negative integer")
		}
		n = n*10 + int(r-'0')
	}
	return n, nil
}
