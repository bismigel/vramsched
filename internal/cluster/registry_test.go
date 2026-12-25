package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/telemetry"
)

func TestRegistryHeartbeatTTLAndPrune(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := NewRegistry(30 * time.Second)
	r.now = func() time.Time { return now }

	if err := r.Heartbeat(Node{}); err == nil {
		t.Fatal("expected node_id validation error")
	}
	if err := r.Heartbeat(Node{
		NodeID:      "node-a",
		GPUVendor:   "nvidia",
		Labels:      map[string]string{"kubernetes.io/hostname": "node-a"},
		VRAMTotalMB: 24576,
		VRAMFreeMB:  20000,
		Models:      map[string]string{"m1": "Active"},
		Endpoint:    "http://node-a:8090",
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Heartbeat(Node{NodeID: "node-b", GPUVendor: "amd", VRAMTotalMB: 16384}); err != nil {
		t.Fatal(err)
	}
	list := r.List()
	if len(list) != 2 || list[0].NodeID != "node-a" {
		t.Fatalf("list = %+v", list)
	}
	if got := list[0].Labels["gpu.vendor"]; got != "nvidia" {
		t.Fatalf("gpu.vendor label = %q", got)
	}
	if _, ok := r.Get("node-a"); !ok {
		t.Fatal("node-a missing")
	}

	// node-a stays alive via heartbeat; node-b expires.
	now = now.Add(20 * time.Second)
	if err := r.Heartbeat(Node{NodeID: "node-a", GPUVendor: "nvidia", VRAMTotalMB: 24576}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(20 * time.Second)
	if _, ok := r.Get("node-b"); ok {
		t.Fatal("node-b should be expired")
	}
	if _, ok := r.Get("node-a"); !ok {
		t.Fatal("node-a should still be alive")
	}
	removed := r.Prune()
	if len(removed) != 1 || removed[0] != "node-b" {
		t.Fatalf("pruned = %v", removed)
	}
}

func TestRegistryRunPruner(t *testing.T) {
	r := NewRegistry(10 * time.Millisecond)
	_ = r.Heartbeat(Node{NodeID: "n"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan []string, 1)
	go r.RunPruner(ctx, 5*time.Millisecond, func(ids []string) { done <- ids })
	time.Sleep(25 * time.Millisecond)
	select {
	case ids := <-done:
		if len(ids) != 1 || ids[0] != "n" {
			t.Fatalf("pruned = %v", ids)
		}
	case <-time.After(time.Second):
		t.Fatal("pruner did not run")
	}
}

func TestRegistryPerGPUAndLeaseReservationsDeepCopy(t *testing.T) {
	r := NewRegistry(30 * time.Second)
	gpus := []telemetry.GPUDevice{
		{Index: 0, Name: "RTX A4500", Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 10000},
		{Index: 1, Name: "GTX 1660 SUPER", Vendor: "nvidia", VRAMTotalMB: 6144, VRAMFreeMB: 5000},
	}
	byGPU := map[string]int64{"0": 18000, "1": 500}
	if err := r.Heartbeat(Node{
		NodeID:             "node-gpu",
		GPUVendor:          "nvidia",
		GPUs:               gpus,
		ReservedVRAMMB:     18500,
		GPULeaseReservedMB: byGPU,
	}); err != nil {
		t.Fatal(err)
	}
	// Mutate caller slices/maps after Heartbeat; registry must be unaffected.
	gpus[0].VRAMFreeMB = 1
	byGPU["0"] = 0
	got, ok := r.Get("node-gpu")
	if !ok {
		t.Fatal("node missing")
	}
	if len(got.GPUs) != 2 || got.GPUs[0].VRAMFreeMB != 10000 {
		t.Fatalf("gpus not deep-copied: %+v", got.GPUs)
	}
	if got.GPULeaseReservedMB["0"] != 18000 {
		t.Fatalf("gpu_lease_reserved_mb not deep-copied: %+v", got.GPULeaseReservedMB)
	}
	if got.ReservedVRAMMB != 18500 {
		t.Fatalf("reserved_vram_mb = %d", got.ReservedVRAMMB)
	}
	// Mutate returned copy; registry must be unaffected.
	got.GPULeaseReservedMB["0"] = 999
	got2, _ := r.Get("node-gpu")
	if got2.GPULeaseReservedMB["0"] != 18000 {
		t.Fatalf("returned copy shares map with registry: %+v", got2.GPULeaseReservedMB)
	}
}
