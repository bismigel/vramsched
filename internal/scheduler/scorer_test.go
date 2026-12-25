package scheduler

import (
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/telemetry"
)

func TestScoreNodesHardFilters(t *testing.T) {
	now := time.Now().UTC()
	nodes := []cluster.Node{
		{
			NodeID: "nvidia-warm", GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 24576, VRAMFreeMB: 4096,
			Labels:        map[string]string{"gpu.vendor": "nvidia"},
			Models:        map[string]string{"llm": string(driver.StateActive)},
			Queued:        map[string]int{"llm": 1},
			LastHeartbeat: now,
		},
		{
			NodeID: "nvidia-cold", GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 24576, VRAMFreeMB: 24000,
			Labels:        map[string]string{"gpu.vendor": "nvidia"},
			Models:        map[string]string{"llm": string(driver.StateSleepingL1)},
			LastHeartbeat: now,
		},
		{
			NodeID: "amd-node", GPUVendor: "amd", GPUAvailable: true,
			VRAMTotalMB: 24576, VRAMFreeMB: 24000,
			Labels:        map[string]string{"gpu.vendor": "amd"},
			LastHeartbeat: now,
		},
		{
			NodeID: "small-nvidia", GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 8192, VRAMFreeMB: 8192,
			Labels:        map[string]string{"gpu.vendor": "nvidia"},
			LastHeartbeat: now,
		},
		{
			NodeID: "stale", GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 24576, VRAMFreeMB: 24000,
			Labels:        map[string]string{"gpu.vendor": "nvidia"},
			LastHeartbeat: now.Add(-time.Minute),
		},
	}
	req := PlacementRequest{
		ModelID:         "llm",
		NodeSelector:    map[string]string{"gpu.vendor": "nvidia"},
		VRAMRequiredMB:  16384,
		SafetyMarginMB:  512,
		MaxHeartbeatAge: 30 * time.Second,
		Now:             now,
	}
	scores := ScoreNodes(nodes, req)
	if len(scores) != 2 {
		t.Fatalf("eligible nodes = %d (%+v), want 2", len(scores), scores)
	}
	// warm: +100 active, does not fit while active (free 4096 < 16384), -10 queued = 90
	// cold: +50 sleepingL1 +20 fits = 70
	if scores[0].Node.NodeID != "nvidia-warm" || scores[0].Score != 90 {
		t.Fatalf("first = %s %d, want nvidia-warm 90", scores[0].Node.NodeID, scores[0].Score)
	}
	if scores[1].Node.NodeID != "nvidia-cold" || scores[1].Score != 70 {
		t.Fatalf("second = %s %d, want nvidia-cold 70", scores[1].Node.NodeID, scores[1].Score)
	}
}

func TestScoreNodesSpillsToIdleNodeWhenWarmBusy(t *testing.T) {
	now := time.Now().UTC()
	busyWarm := cluster.Node{
		NodeID: "busy-warm", GPUVendor: "nvidia", VRAMTotalMB: 24576, VRAMFreeMB: 8192,
		Labels:        map[string]string{"gpu.vendor": "nvidia"},
		Models:        map[string]string{"llm": string(driver.StateActive)},
		Queued:        map[string]int{"llm": 4}, // -40
		LastHeartbeat: now,
	}
	idleCold := cluster.Node{
		NodeID: "idle-cold", GPUVendor: "nvidia", VRAMTotalMB: 24576, VRAMFreeMB: 24000,
		Labels:        map[string]string{"gpu.vendor": "nvidia"},
		Models:        map[string]string{"llm": string(driver.StateUnloaded)},
		LastHeartbeat: now,
	}
	// warm: 100 active + 20 fits - 100 (10 queued) = 20; idle: 20.
	// Tie-break prefers the lower node id, so use 11 queued to force spill.
	busyWarm.Queued["llm"] = 11
	score, ok := SelectNode([]cluster.Node{busyWarm, idleCold}, PlacementRequest{
		ModelID: "llm", NodeSelector: map[string]string{"gpu.vendor": "nvidia"},
		VRAMRequiredMB: 4096, SafetyMarginMB: 512, MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if !ok || score.Node.NodeID != "idle-cold" {
		t.Fatalf("selected %+v, want idle-cold spill", score)
	}
}

func TestScoreNodesPerGPUAndLeaseReservations(t *testing.T) {
	now := time.Now().UTC()
	node := cluster.Node{
		NodeID: "multi-gpu", GPUVendor: "nvidia", GPUAvailable: true,
		VRAMTotalMB: 26614, VRAMFreeMB: 12000,
		GPUs: []telemetry.GPUDevice{
			{Index: 0, Name: "NVIDIA RTX A4500", Vendor: "nvidia", VRAMTotalMB: 20470, VRAMUsedMB: 15000, VRAMFreeMB: 5470},
			{Index: 1, Name: "NVIDIA GeForce GTX 1660 SUPER", Vendor: "nvidia", VRAMTotalMB: 6144, VRAMUsedMB: 0, VRAMFreeMB: 6144},
		},
		ReservedVRAMMB:     5500,
		GPULeaseReservedMB: map[string]int64{"0": 5500},
		Models:             map[string]string{"m": string(driver.StateUnloaded)},
		Labels:             map[string]string{"gpu.vendor": "nvidia"},
		LastHeartbeat:      now,
	}
	// 24 GB single-GPU request cannot fit on any single GPU (20 GB + 6 GB).
	if scores := ScoreNodes([]cluster.Node{node}, PlacementRequest{
		ModelID: "m", RequireModel: true, GPU: "auto", VRAMRequiredMB: 24576, SafetyMarginMB: 512,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	}); len(scores) != 0 {
		t.Fatalf("24GB auto request should not fit single GPU: %+v", scores)
	}
	// 18 GB request fits on GPU0 (20 GB total).
	scores := ScoreNodes([]cluster.Node{node}, PlacementRequest{
		ModelID: "m", RequireModel: true, GPU: "auto", VRAMRequiredMB: 18432, SafetyMarginMB: 512,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if len(scores) != 1 || scores[0].Score != 0 {
		// free 5470 - lease 5500 < need -> no +20
		t.Fatalf("18GB scores = %+v, want score 0 (no fits bonus due lease)", scores)
	}
	// 4 GB request fits on GPU1 without eviction (+20): free 6144 >= 4096+512.
	scores = ScoreNodes([]cluster.Node{node}, PlacementRequest{
		ModelID: "m", RequireModel: true, GPU: "auto", VRAMRequiredMB: 4096, SafetyMarginMB: 512,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if len(scores) != 1 || scores[0].Score != 20 {
		t.Fatalf("4GB scores = %+v, want 20", scores)
	}
	// With a 5500 MB lease on GPU1 too, 4GB no longer fits (+0).
	node.GPULeaseReservedMB["1"] = 5500
	scores = ScoreNodes([]cluster.Node{node}, PlacementRequest{
		ModelID: "m", RequireModel: true, GPU: "auto", VRAMRequiredMB: 4096, SafetyMarginMB: 512,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if len(scores) != 1 || scores[0].Score != 0 {
		t.Fatalf("4GB with GPU1 lease scores = %+v, want 0", scores)
	}
}

func TestScoreNodesRequireModelOptimisticAndGPUName(t *testing.T) {
	now := time.Now().UTC()
	gpuNodeA := cluster.Node{
		NodeID: "node-a", GPUVendor: "nvidia", GPUAvailable: true,
		GPUs: []telemetry.GPUDevice{
			{Index: 0, Name: "NVIDIA RTX A4500", Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 19000},
		},
		Models:        map[string]string{"llm": string(driver.StateActive), "other": string(driver.StateUnloaded)},
		Labels:        map[string]string{"gpu.vendor": "nvidia"},
		LastHeartbeat: now,
	}
	gpuNodeB := cluster.Node{
		NodeID: "node-b", GPUVendor: "nvidia", GPUAvailable: true,
		GPUs: []telemetry.GPUDevice{
			{Index: 0, Name: "NVIDIA GeForce GTX 1660 SUPER", Vendor: "nvidia", VRAMTotalMB: 6144, VRAMFreeMB: 6000},
		},
		Models:        map[string]string{"llm": string(driver.StateUnloaded)},
		Labels:        map[string]string{"gpu.vendor": "nvidia"},
		LastHeartbeat: now,
	}

	// RequireModel filters out nodes that do not advertise the model.
	scores := ScoreNodes([]cluster.Node{gpuNodeA, gpuNodeB}, PlacementRequest{
		ModelID: "missing", RequireModel: true, VRAMRequiredMB: 1024,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if len(scores) != 0 {
		t.Fatalf("RequireModel should filter out nodes without model: %+v", scores)
	}
	// Lease placement (RequireModel false) scores any eligible node.
	scores = ScoreNodes([]cluster.Node{gpuNodeA, gpuNodeB}, PlacementRequest{
		ModelID: "lease-job", RequireModel: false, VRAMRequiredMB: 2048,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if len(scores) != 2 {
		t.Fatalf("lease placement nodes = %d, want 2", len(scores))
	}

	// OptimisticInFlight penalizes by -10 per request.
	scores = ScoreNodes([]cluster.Node{gpuNodeA, gpuNodeB}, PlacementRequest{
		ModelID: "llm", RequireModel: true, VRAMRequiredMB: 1024,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
		OptimisticInFlight: map[string]int{"node-a": 3},
	})
	if len(scores) != 2 {
		t.Fatalf("scores = %+v", scores)
	}
	// node-a: +100 active +20 fits -30 = 90; node-b: +20 fits = 20.
	if scores[0].Node.NodeID != "node-a" || scores[0].Score != 90 {
		t.Fatalf("first = %+v, want node-a 90", scores[0])
	}
	if scores[1].Node.NodeID != "node-b" || scores[1].Score != 20 {
		t.Fatalf("second = %+v, want node-b 20", scores[1])
	}

	// GPU name selector matches only nodes with an A4500.
	scores = ScoreNodes([]cluster.Node{gpuNodeA, gpuNodeB}, PlacementRequest{
		ModelID: "llm", RequireModel: true, GPU: "name:A4500", VRAMRequiredMB: 1024,
		MaxHeartbeatAge: 30 * time.Second, Now: now,
	})
	if len(scores) != 1 || scores[0].Node.NodeID != "node-a" {
		t.Fatalf("name:A4500 scores = %+v, want only node-a", scores)
	}
}
