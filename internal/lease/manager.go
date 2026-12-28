// Package lease implements the GPU Lease API for non-HTTP workloads such as
// QLoRA training, image generation, and batch jobs.
package lease

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	// ErrNotFound is returned for an unknown or expired lease id.
	ErrNotFound = errors.New("lease not found")
	// ErrInvalidRequest is returned for invalid lease parameters.
	ErrInvalidRequest = errors.New("invalid lease request")
)

// Capacity is implemented by the evictor to free VRAM before granting a lease.
type Capacity interface {
	EnsureFree(ctx context.Context, vramMB int64, excludeModel string) error
}

// GPUCapacity is an optional extension for per-GPU lease admission. It
// returns the resolved GPU label (for example "0" or "0,1" or "__all__").
type GPUCapacity interface {
	EnsureFreeForGPU(ctx context.Context, gpu string, vramMB, hostRAMMB int64, priority string, excludeModel string) (string, error)
}

// Duration accepts JSON either as a Go duration string ("5m") or as a number
// of seconds.
type Duration time.Duration

func (d Duration) Duration() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		if strings.TrimSpace(s) == "" {
			*d = 0
			return nil
		}
		v, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", s, err)
		}
		*d = Duration(v)
		return nil
	}
	var seconds float64
	if err := json.Unmarshal(data, &seconds); err == nil {
		*d = Duration(time.Duration(seconds * float64(time.Second)))
		return nil
	}
	return errors.New("duration must be a string like \"5m\" or seconds number")
}

// Request is a lease acquisition request.
type Request struct {
	VRAMMB       int64             `json:"vram_mb"`
	HostRAMMB    int64             `json:"host_ram_mb,omitempty"`
	GPU          string            `json:"gpu,omitempty"`
	NodeSelector map[string]string `json:"node_selector,omitempty"`
	Priority     string            `json:"priority,omitempty"`
	TTL          Duration          `json:"ttl,omitempty"`
	Holder       string            `json:"holder,omitempty"`
}

// Lease is the public view of an active GPU reservation.
type Lease struct {
	ID           string            `json:"id"`
	Holder       string            `json:"holder"`
	VRAMMB       int64             `json:"vram_mb"`
	HostRAMMB    int64             `json:"host_ram_mb,omitempty"`
	GPU          string            `json:"gpu,omitempty"`
	NodeSelector map[string]string `json:"node_selector,omitempty"`
	Priority     string            `json:"priority"`
	TTLSeconds   int64             `json:"ttl_seconds"`
	CreatedAt    time.Time         `json:"created_at"`
	ExpiresAt    time.Time         `json:"expires_at"`
	LastRenewed  time.Time         `json:"last_renewed"`
}

type entry struct {
	lease Lease
	ttl   time.Duration
}

// Manager tracks active leases and enforces their TTLs and VRAM reservations.
type Manager struct {
	capacity   Capacity
	defaultTTL time.Duration
	maxTTL     time.Duration
	now        func() time.Time

	createMu sync.Mutex
	mu       sync.RWMutex
	leases   map[string]*entry
	seq      uint64
}

// NewManager constructs a lease manager.
func NewManager(capacity Capacity, defaultTTL, maxTTL time.Duration) *Manager {
	if defaultTTL <= 0 {
		defaultTTL = 5 * time.Minute
	}
	if maxTTL <= 0 {
		maxTTL = 24 * time.Hour
	}
	if maxTTL < defaultTTL {
		maxTTL = defaultTTL
	}
	return &Manager{
		capacity:   capacity,
		defaultTTL: defaultTTL,
		maxTTL:     maxTTL,
		now:        time.Now,
		leases:     make(map[string]*entry),
	}
}

// DefaultTTL returns the configured default lease TTL.
func (m *Manager) DefaultTTL() time.Duration { return m.defaultTTL }

// MaxTTL returns the configured maximum lease TTL.
func (m *Manager) MaxTTL() time.Duration { return m.maxTTL }

func normalizePriority(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "api":
		return "api", nil
	case "interactive":
		return "interactive", nil
	case "batch":
		return "batch", nil
	default:
		return "", fmt.Errorf("%w: priority must be interactive, api, or batch", ErrInvalidRequest)
	}
}

// Create evicts models as needed and records a new lease.
func (m *Manager) Create(ctx context.Context, req Request) (Lease, error) {
	if req.VRAMMB <= 0 {
		return Lease{}, fmt.Errorf("%w: vram_mb must be > 0", ErrInvalidRequest)
	}
	if req.HostRAMMB < 0 {
		return Lease{}, fmt.Errorf("%w: host_ram_mb must be >= 0", ErrInvalidRequest)
	}
	holder := strings.TrimSpace(req.Holder)
	if holder == "" {
		holder = "anonymous"
	}
	priority, err := normalizePriority(req.Priority)
	if err != nil {
		return Lease{}, err
	}
	for k, v := range req.NodeSelector {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return Lease{}, fmt.Errorf("%w: node_selector keys and values must not be empty", ErrInvalidRequest)
		}
	}
	gpu := strings.TrimSpace(req.GPU)
	if strings.ContainsAny(gpu, " \t\n") {
		return Lease{}, fmt.Errorf("%w: gpu must not contain whitespace", ErrInvalidRequest)
	}
	ttl := req.TTL.Duration()
	if ttl == 0 {
		ttl = m.defaultTTL
	}
	if ttl < 0 {
		return Lease{}, fmt.Errorf("%w: ttl must be > 0", ErrInvalidRequest)
	}
	if ttl > m.maxTTL {
		return Lease{}, fmt.Errorf("%w: ttl %s exceeds maximum %s", ErrInvalidRequest, ttl, m.maxTTL)
	}

	// Serialize admission + reservation so concurrent lease requests cannot
	// both pass the free-VRAM check for the same memory.
	m.createMu.Lock()
	defer m.createMu.Unlock()
	resolvedGPU := gpu
	if m.capacity != nil {
		if gcap, ok := m.capacity.(GPUCapacity); ok {
			got, gerr := gcap.EnsureFreeForGPU(ctx, gpu, req.VRAMMB, req.HostRAMMB, priority, "")
			if gerr != nil {
				return Lease{}, fmt.Errorf("lease admission: %w", gerr)
			}
			if got != "" {
				resolvedGPU = got
			}
		} else if err := m.capacity.EnsureFree(ctx, req.VRAMMB, ""); err != nil {
			return Lease{}, fmt.Errorf("lease admission: %w", err)
		}
	}

	now := m.now().UTC()
	id, err := newID()
	if err != nil {
		return Lease{}, err
	}
	lease := Lease{
		ID:           id,
		Holder:       holder,
		VRAMMB:       req.VRAMMB,
		HostRAMMB:    req.HostRAMMB,
		GPU:          resolvedGPU,
		NodeSelector: cloneMap(req.NodeSelector),
		Priority:     priority,
		TTLSeconds:   int64(ttl / time.Second),
		CreatedAt:    now,
		ExpiresAt:    now.Add(ttl),
		LastRenewed:  now,
	}
	m.mu.Lock()
	m.leases[id] = &entry{lease: lease, ttl: ttl}
	m.mu.Unlock()
	return lease, nil
}

// Renew extends a lease's expiration. A zero ttl reuses the lease's TTL.
func (m *Manager) Renew(id string, ttl time.Duration) (Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.leases[id]
	if !ok {
		return Lease{}, ErrNotFound
	}
	now := m.now().UTC()
	if !now.Before(ent.lease.ExpiresAt) {
		delete(m.leases, id)
		return Lease{}, ErrNotFound
	}
	if ttl == 0 {
		ttl = ent.ttl
	}
	if ttl < 0 || ttl > m.maxTTL {
		return Lease{}, fmt.Errorf("%w: ttl %s exceeds maximum %s", ErrInvalidRequest, ttl, m.maxTTL)
	}
	ent.ttl = ttl
	ent.lease.TTLSeconds = int64(ttl / time.Second)
	ent.lease.LastRenewed = now
	ent.lease.ExpiresAt = now.Add(ttl)
	out := copyLease(ent.lease)
	return out, nil
}

// Delete releases a lease immediately.
func (m *Manager) Delete(id string) (Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.leases[id]
	if !ok {
		return Lease{}, ErrNotFound
	}
	delete(m.leases, id)
	return copyLease(ent.lease), nil
}

// Get returns one lease if active.
func (m *Manager) Get(id string) (Lease, bool) {
	m.mu.RLock()
	ent, ok := m.leases[id]
	if !ok {
		m.mu.RUnlock()
		return Lease{}, false
	}
	out := copyLease(ent.lease)
	m.mu.RUnlock()
	if !m.now().UTC().Before(out.ExpiresAt) {
		m.mu.Lock()
		if ent2, ok := m.leases[id]; ok && !m.now().UTC().Before(ent2.lease.ExpiresAt) {
			delete(m.leases, id)
		}
		m.mu.Unlock()
		return Lease{}, false
	}
	return out, true
}

// List returns active leases ordered by creation time then id, purging expired.
func (m *Manager) List() []Lease {
	m.mu.Lock()
	m.purgeExpiredLocked(m.now().UTC())
	out := make([]Lease, 0, len(m.leases))
	for _, ent := range m.leases {
		out = append(out, copyLease(ent.lease))
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Expire removes leases whose TTL has elapsed and returns them.
func (m *Manager) Expire(now time.Time) []Lease {
	m.mu.Lock()
	defer m.mu.Unlock()
	now = now.UTC()
	var expired []Lease
	for id, ent := range m.leases {
		if !now.Before(ent.lease.ExpiresAt) {
			expired = append(expired, copyLease(ent.lease))
			delete(m.leases, id)
		}
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i].ID < expired[j].ID })
	return expired
}

func (m *Manager) purgeExpiredLocked(now time.Time) {
	for id, ent := range m.leases {
		if !now.Before(ent.lease.ExpiresAt) {
			delete(m.leases, id)
		}
	}
}

// ReservedVRAMMB sums VRAM reserved by active leases.
func (m *Manager) ReservedVRAMMB() int64 {
	return m.ReservedVRAMMBForGPU("")
}

func isHostWideGPULabel(label string) bool {
	g := strings.TrimSpace(label)
	return g == "" || g == "all" || g == "__all__"
}

// activeOnGPULocked reports whether ent reserves VRAM on the given GPU label.
// A host-wide query label matches every lease; a host-wide lease matches every
// GPU.
func activeOnGPULocked(ent *entry, hostWide bool, want []string) bool {
	if hostWide {
		return true
	}
	if isHostWideGPULabel(ent.lease.GPU) {
		return true
	}
	return gpuLabelsOverlap(want, splitGPULabel(ent.lease.GPU))
}

// ReservedVRAMMBForGPU sums VRAM reserved on the given GPU label. A label of
// "", "all", or "__all__" returns the host-wide total. Leases without a GPU
// label count as host-wide reservations.
func (m *Manager) ReservedVRAMMBForGPU(gpu string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.purgeExpiredLocked(m.now().UTC())
	hostWide := isHostWideGPULabel(gpu)
	want := splitGPULabel(gpu)
	var total int64
	for _, ent := range m.leases {
		if activeOnGPULocked(ent, hostWide, want) {
			total += ent.lease.VRAMMB
		}
	}
	return total
}

// ActiveByGPU returns active leases reserving VRAM on the given GPU label,
// using the same resolution semantics as ReservedVRAMMBForGPU: "", "all", or
// "__all__" returns all leases, and host-wide leases match every GPU.
func (m *Manager) ActiveByGPU(gpuLabel string) []Lease {
	m.mu.Lock()
	m.purgeExpiredLocked(m.now().UTC())
	hostWide := isHostWideGPULabel(gpuLabel)
	want := splitGPULabel(gpuLabel)
	out := make([]Lease, 0)
	for _, ent := range m.leases {
		if activeOnGPULocked(ent, hostWide, want) {
			out = append(out, copyLease(ent.lease))
		}
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// ReservedVRAMByGPU returns active lease reservations grouped by GPU label
// ("all" for host-wide / auto leases).
func (m *Manager) ReservedVRAMByGPU() map[string]int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.purgeExpiredLocked(m.now().UTC())
	out := make(map[string]int64)
	for _, ent := range m.leases {
		key := strings.TrimSpace(ent.lease.GPU)
		if key == "" {
			key = "all"
		}
		out[key] += ent.lease.VRAMMB
	}
	return out
}

func splitGPULabel(label string) []string {
	parts := strings.Split(label, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, strings.ToLower(p))
		}
	}
	return out
}

func gpuLabelsOverlap(a, b []string) bool {
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

// Count returns the number of active leases.
func (m *Manager) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.purgeExpiredLocked(m.now().UTC())
	return len(m.leases)
}

// RunSweeper periodically expires leases until ctx is cancelled.
func (m *Manager) RunSweeper(ctx context.Context, interval time.Duration, onExpired func(Lease)) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			for _, l := range m.Expire(now) {
				if onExpired != nil {
					onExpired(l)
				}
			}
		}
	}
}

func newID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate lease id: %w", err)
	}
	return "lse_" + hex.EncodeToString(buf[:]), nil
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

func copyLease(l Lease) Lease {
	l.NodeSelector = cloneMap(l.NodeSelector)
	return l
}

// DecodeRequest strictly decodes a lease JSON request body using a decoder that
// rejects trailing data.
func DecodeRequest(r *bytes.Reader) (Request, error) {
	var req Request
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return Request{}, err
	}
	if dec.More() {
		return Request{}, errors.New("unexpected trailing JSON")
	}
	return req, nil
}
