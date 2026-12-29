// Package doctor provides preflight diagnostics for vramsched configs.
package doctor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/telemetry"
)

// Status is a check result severity.
type Status string

const (
	StatusOK   Status = "OK"
	StatusWarn Status = "WARN"
	StatusFail Status = "FAIL"
)

// Check is one diagnostic result line.
type Check struct {
	Name   string `json:"name"`
	Status Status `json:"status"`
	Detail string `json:"detail"`
	Hint   string `json:"hint,omitempty"`
}

// Report is the ordered set of doctor checks.
type Report struct {
	Checks []Check `json:"checks"`
}

// Failed reports whether any check has FAIL severity.
func (r Report) Failed() bool {
	for _, c := range r.Checks {
		if c.Status == StatusFail {
			return true
		}
	}
	return false
}

// Print writes human-readable diagnostic lines.
func (r Report) Print(w io.Writer) {
	for _, c := range r.Checks {
		fmt.Fprintf(w, "[%s] %s: %s\n", c.Status, c.Name, c.Detail)
		if c.Hint != "" {
			fmt.Fprintf(w, "  Next: %s\n", c.Hint)
		}
	}
}

func listenHint(addr string, err error) string {
	if errors.Is(err, syscall.EADDRINUSE) {
		_, portText, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			return ""
		}
		port, atoiErr := strconv.Atoi(portText)
		if atoiErr != nil || port < 1 || port > 65535 {
			return ""
		}
		return fmt.Sprintf("Run ss -ltnp 'sport = :%d' to see what is listening; choose a different server.listen_addr if needed.", port)
	}
	if errors.Is(err, fs.ErrPermission) {
		return "Choose an unprivileged listen port such as 8080 or check the service account's bind permissions."
	}
	return ""
}

func gpuHint(mode string) string {
	switch mode {
	case "nvidia":
		return "Run nvidia-smi -L as the vramsched service user; check GPU device access in the service or container."
	case "amd":
		return "Run ls -l /dev/kfd /dev/dri as the vramsched service user; check device access and group membership."
	case "auto":
		return "Try nvidia-smi -L (NVIDIA) or ls -l /dev/kfd /dev/dri (AMD) as the vramsched service user."
	default:
		return ""
	}
}

// Run loads and validates the config and runs all preflight checks.
func Run(ctx context.Context, configPath string) Report {
	var checks []Check
	add := func(name string, status Status, format string, args ...any) {
		checks = append(checks, Check{Name: name, Status: status, Detail: fmt.Sprintf(format, args...)})
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		add("config", StatusFail, "%v", err)
		return Report{Checks: checks}
	}
	add("config", StatusOK, "%s validated (%d models)", configPath, len(cfg.Models))

	// GPU visibility + live memory.
	gpuCollector := telemetry.NewCollector(telemetry.Options{
		GPU:             cfg.Telemetry.GPU,
		NvidiaSMIPath:   cfg.Telemetry.NvidiaSMIPath,
		AMDGPUSysfsRoot: cfg.Telemetry.AMDGPUSysfsRoot,
		MeminfoPath:     cfg.Telemetry.MeminfoPath,
	})
	collectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	snap, collectErr := gpuCollector.Collect(collectCtx)
	cancel()
	switch {
	case cfg.Telemetry.GPU == "none":
		add("gpu", StatusOK, "GPU telemetry disabled")
	case collectErr != nil:
		status := StatusFail
		if !cfg.Telemetry.RequireTelemetry && cfg.Telemetry.GPU == "auto" {
			status = StatusWarn
		}
		add("gpu", status, "telemetry error: %v", collectErr)
		if cfg.Telemetry.GPU != "auto" {
			checks[len(checks)-1].Hint = gpuHint(cfg.Telemetry.GPU)
		}
	case snap.GPUAvailable:
		if len(snap.GPUs) > 0 {
			parts := make([]string, 0, len(snap.GPUs))
			for _, gpu := range snap.GPUs {
				name := gpu.Name
				if name == "" {
					name = gpu.Vendor
				}
				parts = append(parts, fmt.Sprintf("gpu%d(%s): %d/%dMB free", gpu.Index, name, gpu.VRAMFreeMB, gpu.VRAMTotalMB))
			}
			add("gpu", StatusOK, "%s detected: %s", snap.GPUVendor, strings.Join(parts, "; "))
		} else {
			add("gpu", StatusOK, "%s detected: %d/%d MB VRAM free, %d MB used",
				snap.GPUVendor, snap.VRAMFreeMB, snap.VRAMTotalMB, snap.VRAMUsedMB)
		}
	case cfg.Telemetry.GPU == "auto" && !cfg.Telemetry.RequireTelemetry:
		add("gpu", StatusWarn, "no GPU telemetry source detected (nvidia-smi / amd sysfs); set telemetry.gpu or require_telemetry: true on GPU nodes")
		checks[len(checks)-1].Hint = gpuHint(cfg.Telemetry.GPU)
	default:
		add("gpu", StatusFail, "GPU telemetry required but unavailable")
		checks[len(checks)-1].Hint = gpuHint(cfg.Telemetry.GPU)
	}

	// Host RAM: always report MemAvailable, never MemFree.
	ram, ramErr := (&telemetry.RAMCollector{Path: cfg.Telemetry.MeminfoPath}).Read(ctx)
	if ramErr != nil {
		add("memavailable", StatusFail, "%v", ramErr)
	} else {
		add("memavailable", StatusOK, "%d MB available of %d MB", ram.AvailableMB, ram.TotalMB)
	}

	// Listen port availability.
	if ln, err := net.Listen("tcp", cfg.Server.ListenAddr); err != nil {
		add("listen_port", StatusFail, "cannot bind %s: %v", cfg.Server.ListenAddr, err)
		checks[len(checks)-1].Hint = listenHint(cfg.Server.ListenAddr, err)
	} else {
		_ = ln.Close()
		add("listen_port", StatusOK, "%s is free", cfg.Server.ListenAddr)
	}

	// Per-model dependency probes.
	client := &http.Client{Timeout: 3 * time.Second}
	for _, m := range cfg.Models {
		switch m.Engine {
		case config.EngineVLLMSleep, config.EnginePinned:
			url := strings.TrimRight(m.Endpoint, "/") + m.HealthPath
			reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
			if reqErr != nil {
				cancel()
				add("model/"+m.Name, StatusFail, "invalid health URL %s: %v", url, reqErr)
				continue
			}
			resp, probeErr := client.Do(req)
			cancel()
			if probeErr != nil {
				add("model/"+m.Name, StatusFail, "%s unreachable: %v", url, probeErr)
				continue
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				add("model/"+m.Name, StatusFail, "%s returned HTTP %d", url, resp.StatusCode)
				continue
			}
			if m.Engine == config.EngineVLLMSleep {
				sleepURL := strings.TrimRight(m.Endpoint, "/") + "/is_sleeping"
				sleepCtx, sleepCancel := context.WithTimeout(ctx, 4*time.Second)
				sreq, serr := http.NewRequestWithContext(sleepCtx, http.MethodGet, sleepURL, nil)
				if serr != nil {
					sleepCancel()
					add("model/"+m.Name, StatusFail, "invalid sleep URL %s: %v", sleepURL, serr)
					continue
				}
				sresp, serr := client.Do(sreq)
				sleepCancel()
				if serr != nil {
					add("model/"+m.Name, StatusFail, "%s unreachable: %v (sleep mode not enabled?)", sleepURL, serr)
					continue
				}
				var payload struct {
					IsSleeping *bool `json:"is_sleeping"`
				}
				decodeErr := json.NewDecoder(io.LimitReader(sresp.Body, 1<<20)).Decode(&payload)
				sresp.Body.Close()
				if sresp.StatusCode < 200 || sresp.StatusCode >= 300 || decodeErr != nil || payload.IsSleeping == nil {
					add("model/"+m.Name, StatusFail,
						"%s returned HTTP %d (sleep mode not enabled: enable VLLM_SERVER_DEV_MODE=1 and --enable-sleep-mode)",
						sleepURL, sresp.StatusCode)
					continue
				}
			}
			add("model/"+m.Name, StatusOK, "%s -> HTTP %d", url, resp.StatusCode)
		case config.EngineProcess:
			binary := m.Command[0]
			if strings.ContainsRune(binary, '/') {
				info, statErr := os.Stat(binary)
				if statErr != nil {
					add("model/"+m.Name, StatusFail, "command %s: %v", binary, statErr)
				} else if info.IsDir() || info.Mode()&0o111 == 0 {
					add("model/"+m.Name, StatusFail, "command %s is not executable", binary)
				} else {
					add("model/"+m.Name, StatusOK, "command %s is executable", binary)
				}
			} else if resolved, lookErr := exec.LookPath(binary); lookErr != nil {
				add("model/"+m.Name, StatusFail, "command %s not found in PATH: %v", binary, lookErr)
			} else {
				add("model/"+m.Name, StatusOK, "command %s found at %s", binary, resolved)
			}
		case config.EngineMock:
			add("model/"+m.Name, StatusOK, "mock engine (no external dependency)")
		case config.EngineK8sPod:
			if m.K8sPod != nil && m.K8sPod.Kubeconfig != "" {
				if _, err := os.Stat(m.K8sPod.Kubeconfig); err != nil {
					add("model/"+m.Name, StatusFail, "kubeconfig %s: %v", m.K8sPod.Kubeconfig, err)
				} else {
					add("model/"+m.Name, StatusOK, "kubeconfig %s found", m.K8sPod.Kubeconfig)
				}
			} else if _, err := os.Stat("/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
				add("model/"+m.Name, StatusOK, "in-cluster service account token found")
			} else {
				add("model/"+m.Name, StatusWarn, "no in-cluster service account token and k8s_pod.kubeconfig not set")
			}
		}
	}

	return Report{Checks: checks}
}
