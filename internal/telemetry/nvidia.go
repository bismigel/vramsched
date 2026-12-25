package telemetry

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// NvidiaCollector queries nvidia-smi for per-GPU VRAM and aggregates totals.
type NvidiaCollector struct {
	Command string
	Runner  CommandRunner
}

// Collect runs nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.used,memory.free.
func (c *NvidiaCollector) Collect(ctx context.Context) (Snapshot, error) {
	command := c.Command
	if command == "" {
		command = "nvidia-smi"
	}
	runner := c.Runner
	if runner == nil {
		runner = ExecRunner
	}
	out, err := runner(ctx, command,
		"--query-gpu=index,uuid,name,memory.total,memory.used,memory.free",
		"--format=csv,noheader,nounits",
	)
	if err != nil {
		return Snapshot{}, fmt.Errorf("telemetry: nvidia-smi: %w", err)
	}
	snap, err := ParseNvidiaSMI(out)
	if err != nil {
		return Snapshot{}, err
	}
	snap.CollectedAt = time.Now().UTC()
	return snap, nil
}

// ParseNvidiaSMI parses CSV rows of:
//   - 6 columns: index,uuid,name,total,used,free
//   - legacy 3 columns: total,used,free (indices assigned sequentially)
func ParseNvidiaSMI(out []byte) (Snapshot, error) {
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	var gpus []GPUDevice
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Split(line, ",")
		var idx int
		var uuid, name string
		var totStr, usedStr, freeStr string
		switch {
		case len(fields) == 3:
			idx = len(gpus)
			uuid = ""
			name = ""
			totStr, usedStr, freeStr = fields[0], fields[1], fields[2]
		case len(fields) >= 6:
			parsedIdx, err := strconv.Atoi(strings.TrimSpace(fields[0]))
			if err != nil || parsedIdx < 0 {
				return Snapshot{}, fmt.Errorf("telemetry: invalid nvidia-smi index in %q", line)
			}
			idx = parsedIdx
			uuid = strings.TrimSpace(fields[1])
			name = strings.TrimSpace(strings.Join(fields[2:len(fields)-3], ","))
			totStr = fields[len(fields)-3]
			usedStr = fields[len(fields)-2]
			freeStr = fields[len(fields)-1]
		default:
			return Snapshot{}, fmt.Errorf("telemetry: unexpected nvidia-smi row %q", line)
		}
		t, err1 := strconv.ParseInt(strings.TrimSpace(totStr), 10, 64)
		u, err2 := strconv.ParseInt(strings.TrimSpace(usedStr), 10, 64)
		f, err3 := strconv.ParseInt(strings.TrimSpace(freeStr), 10, 64)
		if err1 != nil || err2 != nil || err3 != nil {
			return Snapshot{}, fmt.Errorf("telemetry: invalid nvidia-smi numbers in %q", line)
		}
		gpus = append(gpus, GPUDevice{
			Index:       idx,
			UUID:        uuid,
			Name:        name,
			Vendor:      "nvidia",
			VRAMTotalMB: t,
			VRAMUsedMB:  u,
			VRAMFreeMB:  f,
		})
	}
	if len(gpus) == 0 {
		return Snapshot{}, errors.New("telemetry: nvidia-smi returned no GPUs")
	}
	sort.SliceStable(gpus, func(i, j int) bool { return gpus[i].Index < gpus[j].Index })
	var total, used, free int64
	for _, g := range gpus {
		total += g.VRAMTotalMB
		used += g.VRAMUsedMB
		free += g.VRAMFreeMB
	}
	return Snapshot{
		GPUVendor:    "nvidia",
		GPUAvailable: true,
		VRAMTotalMB:  total,
		VRAMUsedMB:   used,
		VRAMFreeMB:   free,
		GPUs:         gpus,
	}, nil
}
