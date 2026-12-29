package scheduler

import (
	"reflect"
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

func checkPlacementEntryPoints(t *testing.T, nodes []cluster.Node, req PlacementRequest) PlacementEvaluation {
	t.Helper()
	evaluation := ExplainPlacement(nodes, req)
	if scores := ScoreNodes(nodes, req); !reflect.DeepEqual(scores, evaluation.Eligible) {
		t.Fatalf("ScoreNodes = %+v, ExplainPlacement eligible = %+v", scores, evaluation.Eligible)
	}
	selected, ok := SelectNode(nodes, req)
	if len(evaluation.Eligible) == 0 {
		if ok {
			t.Fatalf("SelectNode selected %+v with no eligible nodes", selected)
		}
		return evaluation
	}
	if !ok || !reflect.DeepEqual(selected, evaluation.Eligible[0]) {
		t.Fatalf("SelectNode = %+v, %v; want first eligible %+v", selected, ok, evaluation.Eligible[0])
	}
	return evaluation
}

func TestExplainPlacementRejectionCodesAndPrecedence(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	baseNode := func(id string) cluster.Node {
		return cluster.Node{
			NodeID: id, GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 24576, VRAMFreeMB: 24576,
			Labels:        map[string]string{"gpu.vendor": "nvidia"},
			Models:        map[string]string{"m": string(driver.StateActive)},
			LastHeartbeat: now,
		}
	}
	baseReq := PlacementRequest{
		ModelID: "m", NodeSelector: map[string]string{"gpu.vendor": "nvidia"},
		GPU: "auto", VRAMRequiredMB: 1024, MaxHeartbeatAge: 30 * time.Second,
		Now: now, RequireModel: true,
	}

	tests := []struct {
		name string
		node cluster.Node
		req  PlacementRequest
		want NodeRejectionCode
	}{
		{
			name: "stale heartbeat wins over all later filters",
			node: func() cluster.Node {
				n := baseNode("stale")
				n.LastHeartbeat = now.Add(-time.Minute)
				n.Labels = map[string]string{"gpu.vendor": "amd"}
				n.Models = nil
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.GPU = "name:missing"
				return r
			}(),
			want: NodeRejectionStaleHeartbeat,
		},
		{
			name: "selector mismatch wins over model and GPU filters",
			node: func() cluster.Node {
				n := baseNode("selector")
				n.Labels = map[string]string{"gpu.vendor": "amd"}
				n.Models = nil
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.GPU = "name:missing"
				return r
			}(),
			want: NodeRejectionSelectorMismatch,
		},
		{
			name: "required model missing wins over GPU filter",
			node: func() cluster.Node {
				n := baseNode("model")
				n.Models = nil
				n.GPUs = []telemetry.GPUDevice{{Index: 0, Name: "other", VRAMTotalMB: 1}}
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.GPU = "name:A4500"
				return r
			}(),
			want: NodeRejectionRequiredModelMissing,
		},
		{
			name: "GPU resolution failure",
			node: func() cluster.Node {
				n := baseNode("gpu-resolution")
				n.GPUs = []telemetry.GPUDevice{{Index: 0, Name: "other", VRAMTotalMB: 8192}}
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.GPU = "name:A4500"
				return r
			}(),
			want: NodeRejectionGPUSelectorUnavailable,
		},
		{
			name: "explicit GPU without telemetry",
			node: func() cluster.Node {
				n := baseNode("gpu-telemetry")
				n.GPUs = nil
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.GPU = "0"
				return r
			}(),
			want: NodeRejectionGPUSelectorUnavailable,
		},
		{
			name: "auto does not aggregate per GPU capacity",
			node: func() cluster.Node {
				n := baseNode("auto-capacity")
				n.GPUs = []telemetry.GPUDevice{
					{Index: 0, Name: "A4500", VRAMTotalMB: 8192},
					{Index: 1, Name: "A4500", VRAMTotalMB: 8192},
				}
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.VRAMRequiredMB = 12288
				return r
			}(),
			want: NodeRejectionInsufficientTotalVRAM,
		},
		{
			name: "explicit multi GPU aggregate is insufficient",
			node: func() cluster.Node {
				n := baseNode("explicit-capacity")
				n.GPUs = []telemetry.GPUDevice{
					{Index: 0, Name: "A4500", VRAMTotalMB: 8192},
					{Index: 1, Name: "A4500", VRAMTotalMB: 8192},
				}
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.GPU = "0,1"
				r.VRAMRequiredMB = 16385
				return r
			}(),
			want: NodeRejectionInsufficientTotalVRAM,
		},
		{
			name: "host aggregate capacity is insufficient",
			node: func() cluster.Node {
				n := baseNode("host-capacity")
				n.GPUs = nil
				n.VRAMTotalMB = 8192
				return n
			}(),
			req: func() PlacementRequest {
				r := baseReq
				r.VRAMRequiredMB = 12288
				return r
			}(),
			want: NodeRejectionInsufficientTotalVRAM,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluation := checkPlacementEntryPoints(t, []cluster.Node{tt.node}, tt.req)
			if len(evaluation.Eligible) != 0 {
				t.Fatalf("eligible = %+v, want none", evaluation.Eligible)
			}
			if len(evaluation.Rejected) != 1 || evaluation.Rejected[0].NodeID != tt.node.NodeID || evaluation.Rejected[0].Code != tt.want {
				t.Fatalf("rejected = %+v, want %s %s", evaluation.Rejected, tt.node.NodeID, tt.want)
			}
		})
	}
}

func TestExplainPlacementRejectsInInputOrder(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	nodes := []cluster.Node{
		{NodeID: "z-stale", LastHeartbeat: now.Add(-time.Minute)},
		{NodeID: "a-selector", Labels: map[string]string{"gpu.vendor": "amd"}, LastHeartbeat: now},
		{NodeID: "m-model", Labels: map[string]string{"gpu.vendor": "nvidia"}, LastHeartbeat: now},
		{NodeID: "b-gpu", Labels: map[string]string{"gpu.vendor": "nvidia"}, Models: map[string]string{"m": string(driver.StateUnloaded)}, GPUs: []telemetry.GPUDevice{{Index: 0, Name: "other", VRAMTotalMB: 8192}}, LastHeartbeat: now},
		{NodeID: "c-vram", Labels: map[string]string{"gpu.vendor": "nvidia"}, Models: map[string]string{"m": string(driver.StateUnloaded)}, GPUs: []telemetry.GPUDevice{{Index: 0, Name: "A4500", VRAMTotalMB: 1}}, LastHeartbeat: now},
	}
	evaluation := checkPlacementEntryPoints(t, nodes, PlacementRequest{
		ModelID: "m", NodeSelector: map[string]string{"gpu.vendor": "nvidia"},
		GPU: "name:A4500", VRAMRequiredMB: 1024, MaxHeartbeatAge: 30 * time.Second,
		Now: now, RequireModel: true,
	})
	wantIDs := []string{"z-stale", "a-selector", "m-model", "b-gpu", "c-vram"}
	wantCodes := []NodeRejectionCode{
		NodeRejectionStaleHeartbeat, NodeRejectionSelectorMismatch,
		NodeRejectionRequiredModelMissing, NodeRejectionGPUSelectorUnavailable,
		NodeRejectionInsufficientTotalVRAM,
	}
	if len(evaluation.Rejected) != len(wantIDs) {
		t.Fatalf("rejected = %+v, want %d entries", evaluation.Rejected, len(wantIDs))
	}
	for i := range wantIDs {
		if evaluation.Rejected[i].NodeID != wantIDs[i] || evaluation.Rejected[i].Code != wantCodes[i] {
			t.Errorf("rejection %d = %+v, want %s %s", i, evaluation.Rejected[i], wantIDs[i], wantCodes[i])
		}
	}
}

func TestExplainPlacementHeartbeatTTLBoundary(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, tt := range []struct {
		name  string
		age   time.Duration
		stale bool
	}{
		{name: "exact TTL is eligible", age: 30 * time.Second},
		{name: "just over TTL is stale", age: 30*time.Second + time.Nanosecond, stale: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node := cluster.Node{NodeID: "ttl", LastHeartbeat: now.Add(-tt.age)}
			evaluation := checkPlacementEntryPoints(t, []cluster.Node{node}, PlacementRequest{
				MaxHeartbeatAge: 30 * time.Second, Now: now,
			})
			if tt.stale && (len(evaluation.Rejected) != 1 || evaluation.Rejected[0].Code != NodeRejectionStaleHeartbeat) {
				t.Fatalf("evaluation = %+v, want stale rejection", evaluation)
			}
			if !tt.stale && (len(evaluation.Eligible) != 1 || len(evaluation.Rejected) != 0) {
				t.Fatalf("evaluation = %+v, want eligible node", evaluation)
			}
		})
	}
}

func TestExplainPlacementNonPositiveVRAMLegacyCases(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	withGPU := cluster.Node{
		NodeID: "gpu", LastHeartbeat: now,
		GPUs: []telemetry.GPUDevice{{Index: 0, Name: "A4500", VRAMTotalMB: 8192, VRAMFreeMB: 8192}},
	}
	withoutGPU := cluster.Node{NodeID: "host", LastHeartbeat: now}
	tests := []struct {
		name string
		node cluster.Node
		gpu  string
		vram int64
		code NodeRejectionCode
	}{
		{name: "zero with matching explicit GPU", node: withGPU, gpu: "name:A4500", vram: 0},
		{name: "negative with matching explicit GPU", node: withGPU, gpu: "name:A4500", vram: -1},
		{name: "zero with missing explicit GPU", node: withGPU, gpu: "name:missing", vram: 0, code: NodeRejectionGPUSelectorUnavailable},
		{name: "negative with missing explicit GPU", node: withGPU, gpu: "name:missing", vram: -1, code: NodeRejectionGPUSelectorUnavailable},
		{name: "zero explicit GPU without telemetry remains legacy eligible", node: withoutGPU, gpu: "0", vram: 0},
		{name: "negative explicit GPU without telemetry remains legacy eligible", node: withoutGPU, gpu: "0", vram: -1},
		{name: "zero auto without capacity remains eligible", node: withoutGPU, gpu: "auto", vram: 0},
		{name: "negative auto without capacity remains eligible", node: withoutGPU, gpu: "auto", vram: -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluation := checkPlacementEntryPoints(t, []cluster.Node{tt.node}, PlacementRequest{
				GPU: tt.gpu, VRAMRequiredMB: tt.vram, Now: now,
			})
			if tt.code == "" {
				if len(evaluation.Eligible) != 1 || len(evaluation.Rejected) != 0 {
					t.Fatalf("evaluation = %+v, want legacy eligible node", evaluation)
				}
				return
			}
			if len(evaluation.Eligible) != 0 || len(evaluation.Rejected) != 1 || evaluation.Rejected[0].Code != tt.code {
				t.Fatalf("evaluation = %+v, want %s", evaluation, tt.code)
			}
		})
	}
}

func TestExplainPlacementAutoAndExplicitGPUCapacity(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	node := cluster.Node{
		NodeID: "multi", LastHeartbeat: now,
		Models: map[string]string{"m": string(driver.StateUnloaded)},
		GPUs: []telemetry.GPUDevice{
			{Index: 0, Name: "A4500", VRAMTotalMB: 8192, VRAMFreeMB: 8192},
			{Index: 1, Name: "A4500", VRAMTotalMB: 8192, VRAMFreeMB: 8192},
		},
	}
	for _, tt := range []struct {
		name string
		gpu  string
		vram int64
		code NodeRejectionCode
	}{
		{name: "auto requires one GPU to fit", gpu: "auto", vram: 12288, code: NodeRejectionInsufficientTotalVRAM},
		{name: "explicit multi GPU uses aggregate", gpu: "0,1", vram: 12288},
		{name: "explicit multi GPU rejects excess aggregate", gpu: "0,1", vram: 16385, code: NodeRejectionInsufficientTotalVRAM},
		{name: "explicit single GPU rejects excess", gpu: "0", vram: 12288, code: NodeRejectionInsufficientTotalVRAM},
		{name: "auto single GPU capacity is eligible", gpu: "auto", vram: 8192},
	} {
		t.Run(tt.name, func(t *testing.T) {
			evaluation := checkPlacementEntryPoints(t, []cluster.Node{node}, PlacementRequest{
				ModelID: "m", RequireModel: true, GPU: tt.gpu, VRAMRequiredMB: tt.vram, Now: now,
			})
			if tt.code == "" {
				if len(evaluation.Eligible) != 1 || len(evaluation.Rejected) != 0 {
					t.Fatalf("evaluation = %+v, want eligible node", evaluation)
				}
				return
			}
			if len(evaluation.Eligible) != 0 || len(evaluation.Rejected) != 1 || evaluation.Rejected[0].Code != tt.code {
				t.Fatalf("evaluation = %+v, want %s", evaluation, tt.code)
			}
		})
	}
}

func TestExplainPlacementTiesAndScoringSignals(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tieNodes := []cluster.Node{
		{NodeID: "z-node", VRAMTotalMB: 1024, VRAMFreeMB: 1024, Models: map[string]string{"m": string(driver.StateUnloaded)}, LastHeartbeat: now},
		{NodeID: "a-node", VRAMTotalMB: 1024, VRAMFreeMB: 1024, Models: map[string]string{"m": string(driver.StateUnloaded)}, LastHeartbeat: now},
	}
	evaluation := checkPlacementEntryPoints(t, tieNodes, PlacementRequest{ModelID: "m", RequireModel: true, Now: now})
	if len(evaluation.Eligible) != 2 || evaluation.Eligible[0].Node.NodeID != "a-node" || evaluation.Eligible[1].Node.NodeID != "z-node" {
		t.Fatalf("eligible = %+v, want node ID tie break", evaluation.Eligible)
	}

	active := cluster.Node{
		NodeID: "active-low-free", VRAMTotalMB: 24576, VRAMFreeMB: 4096, ReservedVRAMMB: 1024,
		Models: map[string]string{"m": string(driver.StateActive)}, Queued: map[string]int{"m": 2}, LastHeartbeat: now,
	}
	evaluation = checkPlacementEntryPoints(t, []cluster.Node{active}, PlacementRequest{
		ModelID: "m", RequireModel: true, VRAMRequiredMB: 16384, SafetyMarginMB: 512,
		OptimisticInFlight: map[string]int{"active-low-free": 1}, Now: now,
	})
	if len(evaluation.Eligible) != 1 || evaluation.Eligible[0].Score != 70 {
		t.Fatalf("eligible = %+v, want active low-free node with score 70", evaluation.Eligible)
	}
	wantReasons := []string{"active:+100", "queued_penalty"}
	if !reflect.DeepEqual(evaluation.Eligible[0].Reasons, wantReasons) {
		t.Fatalf("reasons = %+v, want %+v", evaluation.Eligible[0].Reasons, wantReasons)
	}
}
