// Package cluster stores node-agent heartbeats for multi-node scheduling.
package cluster

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/bismigel/vramsched/internal/telemetry"
)

// Node is the latest heartbeat snapshot from one node agent.
type Node struct {
	NodeID             string                `json:"node_id"`
	Labels             map[string]string     `json:"labels,omitempty"`
	GPUVendor          string                `json:"gpu_vendor"`
	GPUAvailable       bool                  `json:"gpu_available"`
	VRAMTotalMB        int64                 `json:"vram_total_mb"`
	VRAMUsedMB         int64                 `json:"vram_used_mb"`
	VRAMFreeMB         int64                 `json:"vram_free_mb"`
	GPUs               []telemetry.GPUDevice `json:"gpus,omitempty"`
	ReservedVRAMMB     int64                 `json:"reserved_vram_mb,omitempty"`
	GPULeaseReservedMB map[string]int64      `json:"gpu_lease_reserved_mb,omitempty"`
	MemTotalMB         int64                 `json:"mem_total_mb"`
	MemAvailableMB     int64                 `json:"mem_available_mb"`
	Models             map[string]string     `json:"models,omitempty"`
	Queued             map[string]int        `json:"queued,omitempty"`
	Endpoint           string                `json:"endpoint,omitempty"`
	ActiveLeases       int                   `json:"active_leases"`
	LastHeartbeat      time.Time             `json:"last_heartbeat"`
}

// Registry tracks live nodes with heartbeat TTL expiry.
type Registry struct {
	mu    sync.RWMutex
	nodes map[string]Node
	ttl   time.Duration
	now   func() time.Time
}

// NewRegistry constructs a registry with node heartbeat TTL.
func NewRegistry(ttl time.Duration) *Registry {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &Registry{
		nodes: make(map[string]Node),
		ttl:   ttl,
		now:   time.Now,
	}
}

// TTL returns the heartbeat expiration duration.
func (r *Registry) TTL() time.Duration { return r.ttl }

func (r *Registry) expired(n Node, now time.Time) bool {
	return now.Sub(n.LastHeartbeat) > r.ttl
}

// Heartbeat inserts or updates a node record.
func (r *Registry) Heartbeat(n Node) error {
	if n.NodeID == "" {
		return errors.New("cluster: node_id is required")
	}
	now := r.now().UTC()
	n.LastHeartbeat = now
	n.Labels = cloneMap(n.Labels)
	n.Models = cloneMap(n.Models)
	n.Queued = cloneMapInt(n.Queued)
	if len(n.GPUs) > 0 {
		n.GPUs = append([]telemetry.GPUDevice(nil), n.GPUs...)
	}
	n.GPULeaseReservedMB = cloneMapInt64(n.GPULeaseReservedMB)
	if n.GPUVendor != "" {
		if n.Labels == nil {
			n.Labels = make(map[string]string)
		}
		if _, ok := n.Labels["gpu.vendor"]; !ok {
			n.Labels["gpu.vendor"] = n.GPUVendor
		}
	}
	r.mu.Lock()
	r.nodes[n.NodeID] = n
	r.mu.Unlock()
	return nil
}

// Get returns a live node by id.
func (r *Registry) Get(id string) (Node, bool) {
	r.mu.RLock()
	n, ok := r.nodes[id]
	r.mu.RUnlock()
	if !ok || r.expired(n, r.now().UTC()) {
		return Node{}, false
	}
	return copyNode(n), true
}

// List returns all live nodes sorted by node id.
func (r *Registry) List() []Node {
	now := r.now().UTC()
	r.mu.RLock()
	out := make([]Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		if r.expired(n, now) {
			continue
		}
		out = append(out, copyNode(n))
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

// Prune removes expired nodes and returns their ids.
func (r *Registry) Prune() []string {
	now := r.now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	var removed []string
	for id, n := range r.nodes {
		if r.expired(n, now) {
			removed = append(removed, id)
			delete(r.nodes, id)
		}
	}
	sort.Strings(removed)
	return removed
}

// RunPruner periodically removes expired nodes until ctx is cancelled.
func (r *Registry) RunPruner(ctx context.Context, interval time.Duration, onPruned func([]string)) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if removed := r.Prune(); len(removed) > 0 && onPruned != nil {
				onPruned(removed)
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

func cloneMapInt(in map[string]int) map[string]int {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneMapInt64(in map[string]int64) map[string]int64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyNode(n Node) Node {
	n.Labels = cloneMap(n.Labels)
	n.Models = cloneMap(n.Models)
	n.Queued = cloneMapInt(n.Queued)
	n.GPULeaseReservedMB = cloneMapInt64(n.GPULeaseReservedMB)
	if len(n.GPUs) > 0 {
		n.GPUs = append([]telemetry.GPUDevice(nil), n.GPUs...)
	}
	return n
}
