package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// AMDCollector reads AMD ROCm GPU VRAM from sysfs mem_info_vram_* files and
// falls back to amd-smi JSON output when sysfs is unavailable.
type AMDCollector struct {
	SysfsRoot string
	Command   string
	Runner    CommandRunner
}

// Collect reads /sys/class/drm/card*/device/mem_info_vram_{total,used}.
func (c *AMDCollector) Collect(ctx context.Context) (Snapshot, error) {
	root := c.SysfsRoot
	if root == "" {
		root = "/sys/class/drm"
	}
	snap, found, err := ReadAMDSysfs(root)
	if err != nil {
		return Snapshot{}, err
	}
	if found {
		snap.CollectedAt = time.Now().UTC()
		return snap, nil
	}

	command := c.Command
	if command == "" {
		command = "amd-smi"
	}
	runner := c.Runner
	if runner == nil {
		runner = ExecRunner
	}
	out, err := runner(ctx, command, "monitor", "--json")
	if err != nil {
		return Snapshot{}, fmt.Errorf("telemetry: no sysfs VRAM and amd-smi failed: %w", err)
	}
	snap, err = ParseAMDSMIJSON(out)
	if err != nil {
		return Snapshot{}, err
	}
	snap.CollectedAt = time.Now().UTC()
	return snap, nil
}

// ReadAMDSysfs scans card*/device/mem_info_vram_total and mem_info_vram_used.
func ReadAMDSysfs(root string) (Snapshot, bool, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Snapshot{}, false, nil
		}
		return Snapshot{}, false, fmt.Errorf("telemetry: read %s: %w", root, err)
	}
	type cardEntry struct {
		index int
		name  string
	}
	var cards []cardEntry
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "card") {
			continue
		}
		rest := strings.TrimPrefix(name, "card")
		if rest == "" {
			continue
		}
		idx, err := strconv.Atoi(rest)
		if err != nil || idx < 0 {
			continue
		}
		if _, err := os.Stat(filepath.Join(root, name, "device")); err != nil {
			continue
		}
		cards = append(cards, cardEntry{index: idx, name: name})
	}
	sort.Slice(cards, func(i, j int) bool { return cards[i].index < cards[j].index })

	var gpus []GPUDevice
	for _, card := range cards {
		devDir := filepath.Join(root, card.name, "device")
		totalBytes, err := readIntFile(filepath.Join(devDir, "mem_info_vram_total"))
		if err != nil {
			continue
		}
		usedBytes, err := readIntFile(filepath.Join(devDir, "mem_info_vram_used"))
		if err != nil {
			continue
		}
		if totalBytes <= 0 {
			continue
		}
		totalMB := totalBytes / (1024 * 1024)
		usedMB := usedBytes / (1024 * 1024)
		freeMB := totalMB - usedMB
		if freeMB < 0 {
			freeMB = 0
		}
		uuid := ""
		if b, err := os.ReadFile(filepath.Join(devDir, "unique_id")); err == nil {
			uuid = strings.TrimSpace(string(b))
		}
		name := ""
		if b, err := os.ReadFile(filepath.Join(devDir, "product_name")); err == nil {
			name = strings.TrimSpace(string(b))
		}
		if name == "" {
			if b, err := os.ReadFile(filepath.Join(devDir, "uevent")); err == nil {
				for _, line := range strings.Split(string(b), "\n") {
					if strings.HasPrefix(line, "PCI_SLOT_NAME=") {
						name = strings.TrimSpace(strings.TrimPrefix(line, "PCI_SLOT_NAME="))
						break
					}
				}
			}
		}
		if name == "" {
			name = "AMD GPU"
		}
		gpus = append(gpus, GPUDevice{
			Index:       card.index,
			UUID:        uuid,
			Name:        name,
			Vendor:      "amd",
			VRAMTotalMB: totalMB,
			VRAMUsedMB:  usedMB,
			VRAMFreeMB:  freeMB,
		})
	}
	if len(gpus) == 0 {
		return Snapshot{}, false, nil
	}
	var total, used, free int64
	for _, g := range gpus {
		total += g.VRAMTotalMB
		used += g.VRAMUsedMB
		free += g.VRAMFreeMB
	}
	return Snapshot{
		GPUVendor:    "amd",
		GPUAvailable: true,
		VRAMTotalMB:  total,
		VRAMUsedMB:   used,
		VRAMFreeMB:   free,
		GPUs:         gpus,
	}, true, nil
}

func readIntFile(path string) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
}

// ParseAMDSMIJSON flexibly parses amd-smi JSON output, looking for vram/mem
// usage total and used fields. It supports arrays of GPUs and ignores wrappers.
func ParseAMDSMIJSON(data []byte) (Snapshot, error) {
	var decoded any
	if err := json.Unmarshal(data, &decoded); err != nil {
		return Snapshot{}, fmt.Errorf("telemetry: decode amd-smi JSON: %w", err)
	}
	var gpus []GPUDevice
	var visit func(v any)
	visit = func(v any) {
		switch t := v.(type) {
		case []any:
			for _, item := range t {
				visit(item)
			}
		case map[string]any:
			keys := make([]string, 0, len(t))
			for k := range t {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				lk := strings.ToLower(k)
				if lk == "mem_usage" || lk == "vram" || lk == "vram_usage" || lk == "memory_usage" {
					if m, ok := t[k].(map[string]any); ok {
						tot, okT := sizeMiBFromAny(firstKey(m, "total", "vram_total", "total_vram"))
						usd, okU := sizeMiBFromAny(firstKey(m, "used", "vram_used", "used_vram"))
						if okT && okU {
							free := tot - usd
							if free < 0 {
								free = 0
							}
							gpus = append(gpus, GPUDevice{
								Index:       len(gpus),
								Name:        "AMD GPU",
								Vendor:      "amd",
								VRAMTotalMB: tot,
								VRAMUsedMB:  usd,
								VRAMFreeMB:  free,
							})
							return
						}
					}
				}
			}
			for _, k := range keys {
				visit(t[k])
			}
		}
	}
	visit(decoded)
	if len(gpus) == 0 {
		return Snapshot{}, errors.New("telemetry: amd-smi JSON contained no VRAM usage")
	}
	var total, used, free int64
	for _, g := range gpus {
		total += g.VRAMTotalMB
		used += g.VRAMUsedMB
		free += g.VRAMFreeMB
	}
	return Snapshot{
		GPUVendor:    "amd",
		GPUAvailable: true,
		VRAMTotalMB:  total,
		VRAMUsedMB:   used,
		VRAMFreeMB:   free,
		GPUs:         gpus,
	}, nil
}

func firstKey(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	return nil
}

// sizeMiBFromAny parses a value with optional unit suffix ("16.5 GiB",
// "16368 MiB", "17179869184 B", or a raw byte integer) into MiB.
func sizeMiBFromAny(v any) (int64, bool) {
	switch t := v.(type) {
	case float64:
		return normalizeRawSize(t), true
	case int64:
		return normalizeRawSize(float64(t)), true
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return 0, false
		}
		return normalizeRawSize(f), true
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0, false
		}
		i := 0
		for i < len(s) && (s[i] == '+' || s[i] == '-' || s[i] == '.' || (s[i] >= '0' && s[i] <= '9')) {
			i++
		}
		numStr := strings.TrimSpace(s[:i])
		unit := strings.ToLower(strings.TrimSpace(s[i:]))
		val, err := strconv.ParseFloat(numStr, 64)
		if err != nil {
			return 0, false
		}
		switch unit {
		case "":
			return normalizeRawSize(val), true
		case "b", "byte", "bytes":
			return int64(math.Round(val / (1024 * 1024))), true
		case "k", "kb", "kib":
			return int64(math.Round(val / 1024)), true
		case "m", "mb", "mib":
			return int64(math.Round(val)), true
		case "g", "gb", "gib":
			return int64(math.Round(val * 1024)), true
		case "t", "tb", "tib":
			return int64(math.Round(val * 1024 * 1024)), true
		default:
			return 0, false
		}
	}
	return 0, false
}

func normalizeRawSize(val float64) int64 {
	if val > float64(1<<20) {
		return int64(math.Round(val / (1024 * 1024)))
	}
	return int64(math.Round(val))
}
