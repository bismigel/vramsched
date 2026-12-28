package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/telemetry"
)

// watchMode is the subset of a mode status needed by the watch view.
type watchMode struct {
	Name           string
	Alias          string
	ActiveOption   string
	ActiveModel    string
	Switching      bool
	SwitchingTo    string
	SwitchingPhase string
	ElapsedSeconds *float64
	ETASeconds     *float64
}

// watchData is the pure input to renderWatch.
type watchData struct {
	URL   string
	Now   time.Time
	Demo  bool
	Auth  bool
	Error []string

	StatusOK bool
	Models   []manager.ModelSnapshot

	TelemetryOK bool
	Telemetry   telemetry.Snapshot

	ModesOK bool
	Modes   []watchMode

	LeasesOK bool
	Leases   []lease.Lease
}

const (
	ansiHomeClear = "\x1b[H\x1b[2J"
	ansiReset     = "\x1b[0m"
	ansiRed       = "\x1b[31m"
	ansiGreen     = "\x1b[32m"
	ansiYellow    = "\x1b[33m"
	ansiBlue      = "\x1b[34m"
	ansiGrey      = "\x1b[90m"
)

func paint(s, code string, enabled bool) string {
	if !enabled || code == "" {
		return s
	}
	return code + s + ansiReset
}

func colorEnabled(tty, color bool) bool {
	if !tty || !color {
		return false
	}
	if _, ok := os.LookupEnv("NO_COLOR"); ok {
		return false
	}
	return true
}

func stateColor(state string) string {
	switch {
	case state == "Active":
		return ansiGreen
	case state == "Starting":
		return ansiYellow
	case strings.HasPrefix(state, "Sleeping"):
		return ansiBlue
	case state == "Unloaded" || state == "Stopping":
		return ansiGrey
	default:
		return ""
	}
}

func renderBar(value, total int64, width int) string {
	if width <= 0 {
		return ""
	}
	if total <= 0 {
		return strings.Repeat("░", width)
	}
	if value < 0 {
		value = 0
	}
	if value > total {
		value = total
	}
	filled := int((value*int64(width) + total/2) / total)
	if filled < 0 {
		filled = 0
	}
	if filled > width {
		filled = width
	}
	return strings.Repeat("█", filled) + strings.Repeat("░", width-filled)
}

func gpuBar(used, total, reserved int64, width int) string {
	if total <= 0 {
		return renderBar(0, 0, width)
	}
	if used < 0 {
		used = 0
	}
	if used > total {
		used = total
	}
	if reserved < 0 {
		reserved = 0
	}
	if reserved > total {
		reserved = total
	}
	usedCells := int((used*int64(width) + total/2) / total)
	resCells := int((reserved*int64(width) + total/2) / total)
	if usedCells > width {
		usedCells = width
	}
	if resCells > width {
		resCells = width
	}
	if usedCells+resCells > width {
		resCells = width - usedCells
		if resCells < 0 {
			resCells = 0
		}
	}
	return strings.Repeat("█", usedCells) + strings.Repeat("▒", resCells) + strings.Repeat("░", width-usedCells-resCells)
}

func reservedForGPU(leases []lease.Lease, index int) int64 {
	idx := strconv.Itoa(index)
	var sum int64
	for _, l := range leases {
		label := strings.TrimSpace(l.GPU)
		if label == "" || label == "all" || label == "__all__" {
			sum += l.VRAMMB
			continue
		}
		for _, part := range strings.Split(label, ",") {
			if strings.TrimSpace(part) == idx {
				sum += l.VRAMMB
				break
			}
		}
	}
	return sum
}

func formatSeconds(v float64) string {
	if v < 0 {
		v = 0
	}
	if v == float64(int64(v)) {
		return fmt.Sprintf("%ds", int64(v))
	}
	return fmt.Sprintf("%.1fs", v)
}

func formatModelTransition(m manager.ModelSnapshot, now time.Time) string {
	if m.Transition == "" && m.TransitionPhase == "" {
		return "-"
	}
	var parts []string
	if m.Transition != "" {
		parts = append(parts, m.Transition)
	}
	if m.TransitionPhase != "" {
		parts = append(parts, m.TransitionPhase)
	}
	label := strings.Join(parts, "/")
	var start *time.Time
	switch {
	case m.TransitionPhaseStartedAt != nil:
		start = m.TransitionPhaseStartedAt
	case m.TransitionStartedAt != nil:
		start = m.TransitionStartedAt
	case !m.StateSince.IsZero():
		t := m.StateSince
		start = &t
	}
	if start != nil && !now.Before(*start) {
		label += fmt.Sprintf(" %.1fs", now.Sub(*start).Seconds())
	}
	return label
}

func formatWatchMode(m watchMode) string {
	active := m.ActiveOption
	if active == "" {
		active = "off"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "MODE %s → %s", m.Name, active)
	if m.Alias != "" {
		fmt.Fprintf(&b, " (%s)", m.Alias)
	}
	if m.Switching {
		fmt.Fprintf(&b, "   switching→%s", m.SwitchingTo)
		if m.SwitchingPhase != "" {
			fmt.Fprintf(&b, " phase=%s", m.SwitchingPhase)
		}
		if m.ElapsedSeconds != nil {
			fmt.Fprintf(&b, " elapsed=%s", formatSeconds(*m.ElapsedSeconds))
		}
		if m.ETASeconds != nil {
			fmt.Fprintf(&b, " eta=%s", formatSeconds(*m.ETASeconds))
		}
	}
	return b.String()
}

func formatLeaseGPU(gpu string) string {
	gpu = strings.TrimSpace(gpu)
	switch gpu {
	case "", "all", "__all__":
		return "gpu*"
	}
	if _, err := strconv.Atoi(gpu); err == nil {
		return "gpu" + gpu
	}
	if strings.Contains(gpu, ",") {
		parts := strings.Split(gpu, ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		return "gpu" + strings.Join(parts, ",")
	}
	return "gpu:" + gpu
}

// renderWatch writes one frame of the watch view. It is pure: no clock, env or
// terminal probing is performed except for the NO_COLOR override.
func renderWatch(w io.Writer, data watchData, tty bool, color bool) {
	color = colorEnabled(tty, color)
	now := data.Now
	if now.IsZero() {
		now = time.Now()
	}
	var b strings.Builder
	if tty {
		b.WriteString(ansiHomeClear)
	}

	// Header.
	fmt.Fprintf(&b, "vramsched %s  %s", data.URL, now.Format("15:04:05"))
	if data.Demo {
		b.WriteString("  [demo]")
	}
	b.WriteByte('\n')

	// GPU panels.
	if len(data.Telemetry.GPUs) == 0 {
		b.WriteString("GPU (no telemetry)\n")
	} else {
		for _, g := range data.Telemetry.GPUs {
			name := g.Name
			if name == "" {
				name = "GPU"
			}
			reserved := int64(0)
			if data.LeasesOK {
				reserved = reservedForGPU(data.Leases, g.Index)
			}
			bar := gpuBar(g.VRAMUsedMB, g.VRAMTotalMB, reserved, 20)
			if g.VRAMTotalMB <= 0 {
				fmt.Fprintf(&b, "GPU %d %-14s %s  no telemetry\n", g.Index, name, bar)
				continue
			}
			fmt.Fprintf(&b, "GPU %d %-14s %s  %d/%d MB", g.Index, name, bar, g.VRAMUsedMB, g.VRAMTotalMB)
			if reserved > 0 {
				fmt.Fprintf(&b, "   leases %d MB", reserved)
			}
			b.WriteByte('\n')
		}
	}

	// RAM panel.
	ramBar := renderBar(data.Telemetry.MemAvailableMB, data.Telemetry.MemTotalMB, 20)
	if data.Telemetry.MemTotalMB <= 0 {
		fmt.Fprintf(&b, "RAM             %s  no telemetry\n", ramBar)
	} else {
		fmt.Fprintf(&b, "RAM             %s  %d/%d MB available\n", ramBar,
			data.Telemetry.MemAvailableMB, data.Telemetry.MemTotalMB)
	}

	// Model table.
	if !data.StatusOK {
		b.WriteString("MODEL (unavailable)\n")
	} else {
		fmt.Fprintf(&b, "%-21s %-10s %-4s %-6s %-8s %-6s %s\n",
			"MODEL", "STATE", "GPU", "VRAM", "INFLIGHT", "QUEUED", "TRANSITION")
		for _, m := range data.Models {
			state := string(m.State)
			stateCell := paint(fmt.Sprintf("%-10s", state), stateColor(state), color)
			gpu := m.GPU
			if gpu == "" {
				gpu = "-"
			}
			fmt.Fprintf(&b, "%-21s %s %-4s %-6d %-8d %-6d %s\n",
				m.ID, stateCell, gpu, m.VRAMRequiredMB, m.InFlight, m.Queued,
				formatModelTransition(m, now))
		}
	}

	// Modes.
	switch {
	case !data.ModesOK:
		b.WriteString("MODE (unavailable)\n")
	case len(data.Modes) == 0:
		b.WriteString("MODE (none)\n")
	default:
		for _, m := range data.Modes {
			b.WriteString(formatWatchMode(m))
			b.WriteByte('\n')
		}
	}

	// Leases.
	switch {
	case !data.LeasesOK:
		b.WriteString("LEASES unavailable\n")
	case len(data.Leases) == 0:
		b.WriteString("LEASES (none)\n")
	default:
		for i, l := range data.Leases {
			prefix := "LEASES "
			if i > 0 {
				prefix = "       "
			}
			expires := "-"
			if !l.ExpiresAt.IsZero() {
				expires = l.ExpiresAt.Local().Format("15:04:05")
			}
			fmt.Fprintf(&b, "%s%s %s %dMB expires %s\n", prefix, l.ID, formatLeaseGPU(l.GPU), l.VRAMMB, expires)
		}
	}

	// Error lines.
	if data.Auth {
		b.WriteString(paint("admin token required (--token / VRAMSCHED_ADMIN_TOKEN)", ansiRed, color))
		b.WriteByte('\n')
	}
	for _, e := range data.Error {
		b.WriteString(paint("ERROR: "+e, ansiRed, color))
		b.WriteByte('\n')
	}

	_, _ = io.WriteString(w, b.String())
}

// watchHTTPError carries the non-2xx response so 401 can be handled distinctly.
type watchHTTPError struct {
	status int
	body   string
}

func (e *watchHTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.status, e.body)
}

func getWatchJSON(ctx context.Context, client *http.Client, target, token string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &watchHTTPError{status: resp.StatusCode, body: strings.TrimSpace(string(body))}
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

func recordWatchFetchError(data *watchData, path string, err error) {
	var he *watchHTTPError
	if errors.As(err, &he) && he.status == http.StatusUnauthorized {
		data.Auth = true
		return
	}
	data.Error = append(data.Error, fmt.Sprintf("%s: %v", path, err))
}

type watchModeStatusJSON struct {
	Name                    string   `json:"name"`
	Alias                   string   `json:"alias"`
	ActiveOption            string   `json:"active_option"`
	ActiveModel             string   `json:"active_model"`
	Switching               bool     `json:"switching"`
	SwitchingTo             string   `json:"switching_to"`
	SwitchingPhase          string   `json:"switching_phase"`
	SwitchingElapsedSeconds *float64 `json:"switching_elapsed_seconds"`
	ETASeconds              *float64 `json:"eta_seconds"`
}

type watchStatusJSON struct {
	Models         []manager.ModelSnapshot `json:"models"`
	Demo           bool                    `json:"demo"`
	ActiveLeases   []lease.Lease           `json:"active_leases"`
	LeaseCount     int                     `json:"lease_count"`
	ReservedVRAMMB int64                   `json:"reserved_vram_mb"`
}

func fetchWatchData(ctx context.Context, client *http.Client, base, token string) watchData {
	data := watchData{URL: base, Now: time.Now()}

	var st watchStatusJSON
	if err := getWatchJSON(ctx, client, base+"/status", token, &st); err != nil {
		recordWatchFetchError(&data, "/status", err)
	} else {
		data.StatusOK = true
		data.Models = st.Models
		data.Demo = st.Demo
	}

	var snap telemetry.Snapshot
	if err := getWatchJSON(ctx, client, base+"/debug/telemetry", token, &snap); err != nil {
		recordWatchFetchError(&data, "/debug/telemetry", err)
	} else {
		data.TelemetryOK = true
		data.Telemetry = snap
	}

	var modesResp struct {
		Data []watchModeStatusJSON `json:"data"`
	}
	if err := getWatchJSON(ctx, client, base+"/api/v1/modes", token, &modesResp); err != nil {
		recordWatchFetchError(&data, "/api/v1/modes", err)
	} else {
		data.ModesOK = true
		for _, m := range modesResp.Data {
			data.Modes = append(data.Modes, watchMode{
				Name:           m.Name,
				Alias:          m.Alias,
				ActiveOption:   m.ActiveOption,
				ActiveModel:    m.ActiveModel,
				Switching:      m.Switching,
				SwitchingTo:    m.SwitchingTo,
				SwitchingPhase: m.SwitchingPhase,
				ElapsedSeconds: m.SwitchingElapsedSeconds,
				ETASeconds:     m.ETASeconds,
			})
		}
	}

	var leasesResp struct {
		Data []lease.Lease `json:"data"`
	}
	if err := getWatchJSON(ctx, client, base+"/v1/leases", token, &leasesResp); err != nil {
		recordWatchFetchError(&data, "/v1/leases", err)
	} else {
		data.LeasesOK = true
		data.Leases = leasesResp.Data
	}

	return data
}

func stdoutIsTTY() bool {
	fi, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

func watchLoop(ctx context.Context, w io.Writer, base, token string, client *http.Client, interval time.Duration, tty, color bool) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		data := fetchWatchData(ctx, client, base, token)
		if ctx.Err() != nil {
			return nil
		}
		renderWatch(w, data, tty, color)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
