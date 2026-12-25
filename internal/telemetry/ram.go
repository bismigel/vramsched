package telemetry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// RAMInfo is host memory read from /proc/meminfo.
type RAMInfo struct {
	TotalMB     int64 `json:"total_mb"`
	AvailableMB int64 `json:"available_mb"`
}

// RAMCollector parses /proc/meminfo for MemTotal and MemAvailable.
type RAMCollector struct {
	Path string
}

// Read reads and parses the configured meminfo file.
func (c *RAMCollector) Read(ctx context.Context) (RAMInfo, error) {
	if err := ctx.Err(); err != nil {
		return RAMInfo{}, err
	}
	path := c.Path
	if path == "" {
		path = "/proc/meminfo"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return RAMInfo{}, fmt.Errorf("telemetry: read %s: %w", path, err)
	}
	return ParseMeminfo(data)
}

// ParseMeminfo extracts MemTotal and MemAvailable (never MemFree).
func ParseMeminfo(data []byte) (RAMInfo, error) {
	var info RAMInfo
	var haveTotal, haveAvailable bool
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		key := strings.TrimSuffix(fields[0], ":")
		value, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch key {
		case "MemTotal":
			info.TotalMB = value / 1024
			haveTotal = true
		case "MemAvailable":
			info.AvailableMB = value / 1024
			haveAvailable = true
		}
	}
	if !haveTotal {
		return RAMInfo{}, errors.New("telemetry: meminfo missing MemTotal")
	}
	if !haveAvailable {
		return RAMInfo{}, errors.New("telemetry: meminfo missing MemAvailable")
	}
	return info, nil
}

// Collect returns a snapshot with host RAM only (no GPU fields).
func (c *RAMCollector) Collect(ctx context.Context) (Snapshot, error) {
	info, err := c.Read(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		GPUVendor:      "cpu",
		MemTotalMB:     info.TotalMB,
		MemAvailableMB: info.AvailableMB,
		CollectedAt:    time.Now().UTC(),
	}, nil
}
