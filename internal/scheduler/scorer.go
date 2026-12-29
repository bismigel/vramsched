package scheduler

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/telemetry"
)

// PlacementRequest describes a model placement decision.
type PlacementRequest struct {
	ModelID            string
	NodeSelector       map[string]string
	GPU                string
	VRAMRequiredMB     int64
	SafetyMarginMB     int64
	MaxHeartbeatAge    time.Duration
	Now                time.Time
	RequireModel       bool
	OptimisticInFlight map[string]int
}

// NodeScore is one eligible node with its soft score and explanation.
type NodeScore struct {
	Node    cluster.Node `json:"node"`
	Score   int          `json:"score"`
	Reasons []string     `json:"reasons,omitempty"`
}

// NodeRejectionCode identifies the first placement filter that rejected a node.
type NodeRejectionCode string

const (
	NodeRejectionStaleHeartbeat         NodeRejectionCode = "stale_heartbeat"
	NodeRejectionSelectorMismatch       NodeRejectionCode = "selector_mismatch"
	NodeRejectionRequiredModelMissing   NodeRejectionCode = "required_model_missing"
	NodeRejectionGPUSelectorUnavailable NodeRejectionCode = "gpu_selector_unavailable"
	NodeRejectionInsufficientTotalVRAM  NodeRejectionCode = "insufficient_total_vram"
)

// NodeRejection explains why a node was not eligible for placement.
type NodeRejection struct {
	NodeID string            `json:"node_id"`
	Code   NodeRejectionCode `json:"code"`
}

// PlacementEvaluation contains eligible nodes and ordered rejection reasons.
type PlacementEvaluation struct {
	Eligible []NodeScore     `json:"eligible"`
	Rejected []NodeRejection `json:"rejected"`
}

// ExplainPlacement hard-filters nodes by heartbeat freshness, node_selector,
// model presence (when RequireModel is true), per-GPU or aggregate total VRAM
// capacity, then soft-scores eligible nodes:
//
//	+100 model already Active on node
//	+50  model SleepingL1 on node
//	+20  fits in live free VRAM (minus lease reservations) without eviction
//	-10  per queued or optimistic in-flight request on node
func ExplainPlacement(nodes []cluster.Node, req PlacementRequest) PlacementEvaluation {
	now := req.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var evaluation PlacementEvaluation
	for _, node := range nodes {
		if req.MaxHeartbeatAge > 0 && now.Sub(node.LastHeartbeat) > req.MaxHeartbeatAge {
			evaluation.Rejected = append(evaluation.Rejected, NodeRejection{NodeID: node.NodeID, Code: NodeRejectionStaleHeartbeat})
			continue
		}
		if !matchesSelector(node, req.NodeSelector) {
			evaluation.Rejected = append(evaluation.Rejected, NodeRejection{NodeID: node.NodeID, Code: NodeRejectionSelectorMismatch})
			continue
		}
		if req.RequireModel {
			if _, ok := node.Models[req.ModelID]; !ok {
				evaluation.Rejected = append(evaluation.Rejected, NodeRejection{NodeID: node.NodeID, Code: NodeRejectionRequiredModelMissing})
				continue
			}
		}

		resolved, rejectionCode := filterNodeCapacity(node, req)
		if rejectionCode != "" {
			evaluation.Rejected = append(evaluation.Rejected, NodeRejection{NodeID: node.NodeID, Code: rejectionCode})
			continue
		}

		score := 0
		var reasons []string
		switch node.Models[req.ModelID] {
		case string(driver.StateActive):
			score += 100
			reasons = append(reasons, "active:+100")
		case string(driver.StateSleepingL1):
			score += 50
			reasons = append(reasons, "sleepingL1:+50")
		}
		if nodeFits(req, node, resolved) {
			score += 20
			reasons = append(reasons, "fits_without_eviction:+20")
		}
		queued := 0
		for _, n := range node.Queued {
			queued += n
		}
		queued += req.OptimisticInFlight[node.NodeID]
		if queued > 0 {
			score -= 10 * queued
			reasons = append(reasons, "queued_penalty")
		}
		evaluation.Eligible = append(evaluation.Eligible, NodeScore{Node: node, Score: score, Reasons: reasons})
	}
	sort.SliceStable(evaluation.Eligible, func(i, j int) bool {
		if evaluation.Eligible[i].Score != evaluation.Eligible[j].Score {
			return evaluation.Eligible[i].Score > evaluation.Eligible[j].Score
		}
		return evaluation.Eligible[i].Node.NodeID < evaluation.Eligible[j].Node.NodeID
	})
	return evaluation
}

// ScoreNodes returns the eligible nodes from ExplainPlacement, ranked by score.
func ScoreNodes(nodes []cluster.Node, req PlacementRequest) []NodeScore {
	return ExplainPlacement(nodes, req).Eligible
}

// SelectNode returns the highest-scoring eligible node, if any.
func SelectNode(nodes []cluster.Node, req PlacementRequest) (NodeScore, bool) {
	scores := ScoreNodes(nodes, req)
	if len(scores) == 0 {
		return NodeScore{}, false
	}
	return scores[0], true
}

func filterNodeCapacity(node cluster.Node, req PlacementRequest) ([]telemetry.GPUDevice, NodeRejectionCode) {
	if req.VRAMRequiredMB <= 0 {
		if len(node.GPUs) > 0 && !isAutoSpec(req.GPU) {
			resolved, err := telemetry.ResolveGPUs(node.GPUs, req.GPU)
			if err != nil {
				return nil, NodeRejectionGPUSelectorUnavailable
			}
			return resolved, ""
		}
		return node.GPUs, ""
	}
	if len(node.GPUs) > 0 {
		resolved, err := telemetry.ResolveGPUs(node.GPUs, req.GPU)
		if err != nil {
			return nil, NodeRejectionGPUSelectorUnavailable
		}
		if isAutoSpec(req.GPU) {
			for _, g := range resolved {
				if g.VRAMTotalMB >= req.VRAMRequiredMB {
					return resolved, ""
				}
			}
			return nil, NodeRejectionInsufficientTotalVRAM
		}
		var total int64
		for _, g := range resolved {
			total += g.VRAMTotalMB
		}
		if total < req.VRAMRequiredMB {
			return nil, NodeRejectionInsufficientTotalVRAM
		}
		return resolved, ""
	}
	if !isAutoSpec(req.GPU) {
		return nil, NodeRejectionGPUSelectorUnavailable
	}
	if node.VRAMTotalMB < req.VRAMRequiredMB {
		return nil, NodeRejectionInsufficientTotalVRAM
	}
	return nil, ""
}

func nodeFits(req PlacementRequest, node cluster.Node, resolved []telemetry.GPUDevice) bool {
	need := req.VRAMRequiredMB + req.SafetyMarginMB
	if req.VRAMRequiredMB == 0 {
		return true
	}
	if len(node.GPUs) > 0 {
		if isAutoSpec(req.GPU) {
			for _, g := range resolved {
				if g.VRAMTotalMB < req.VRAMRequiredMB {
					continue
				}
				avail := g.VRAMFreeMB - nodeGPULeaseReserved(node, g.Index)
				if avail >= need {
					return true
				}
			}
			return false
		}
		var free, reserved int64
		for _, g := range resolved {
			free += g.VRAMFreeMB
			reserved += nodeGPULeaseReserved(node, g.Index)
		}
		return free-reserved >= need
	}
	return node.VRAMFreeMB-node.ReservedVRAMMB >= need
}

func nodeGPULeaseReserved(node cluster.Node, gpuIndex int) int64 {
	if len(node.GPULeaseReservedMB) > 0 {
		var total int64
		key := strconv.Itoa(gpuIndex)
		for k, v := range node.GPULeaseReservedMB {
			lk := strings.TrimSpace(strings.ToLower(k))
			if lk == "" || lk == "all" || lk == "__all__" || lk == key || labelContains(lk, key) {
				total += v
			}
		}
		return total
	}
	return node.ReservedVRAMMB
}

func labelContains(label, key string) bool {
	for _, part := range strings.Split(label, ",") {
		if strings.TrimSpace(part) == key {
			return true
		}
	}
	return false
}

func matchesSelector(node cluster.Node, selector map[string]string) bool {
	for k, v := range selector {
		got, ok := node.Labels[k]
		if !ok && k == "gpu.vendor" {
			got = node.GPUVendor
			ok = got != ""
		}
		if !ok || got != v {
			return false
		}
	}
	return true
}
