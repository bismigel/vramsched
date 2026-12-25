// Command node-agent runs per-node telemetry, local engine supervision, and
// heartbeats to the central vramsched scheduler.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bismigel/vramsched/internal/app"
	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "vramsched-node-agent: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "config.example.yaml", "path to YAML configuration")
	logLevel := flag.String("log-level", "info", "log level (debug, info, warn, error)")
	nodeIDFlag := flag.String("node-id", "", "node id (overrides cluster.node_id and NODE_NAME)")
	labelsFlag := flag.String("labels", "", "comma-separated node labels key=value (overrides/merges config)")
	schedulerURLFlag := flag.String("scheduler-url", "", "central scheduler URL (overrides cluster.scheduler_url)")
	listenAddrFlag := flag.String("listen-addr", "", "agent listen address (overrides cluster.agent_listen_addr)")
	advertiseURLFlag := flag.String("advertise-url", "", "agent URL advertised in heartbeats")
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("invalid -log-level %q: %w", *logLevel, err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	if *listenAddrFlag != "" {
		cfg.Cluster.AgentListenAddr = *listenAddrFlag
	}
	if *schedulerURLFlag != "" {
		cfg.Cluster.SchedulerURL = *schedulerURLFlag
	}
	if *advertiseURLFlag != "" {
		cfg.Cluster.AdvertiseURL = *advertiseURLFlag
	}
	if *nodeIDFlag != "" {
		cfg.Cluster.NodeID = *nodeIDFlag
	}

	labels := map[string]string{}
	for k, v := range cfg.Cluster.NodeLabels {
		labels[k] = v
	}
	if *labelsFlag != "" {
		parsed, err := parseLabels(*labelsFlag)
		if err != nil {
			return err
		}
		for k, v := range parsed {
			labels[k] = v
		}
	}
	nodeID := cfg.Cluster.NodeID
	if nodeID == "" {
		nodeID = os.Getenv("NODE_NAME")
	}
	if nodeID == "" {
		if host, err := os.Hostname(); err == nil {
			nodeID = host
		}
	}
	if nodeID == "" {
		return errors.New("node id is required (use -node-id, cluster.node_id, or NODE_NAME)")
	}
	if _, ok := labels["kubernetes.io/hostname"]; !ok {
		labels["kubernetes.io/hostname"] = nodeID
	}
	schedulerURL := strings.TrimRight(cfg.Cluster.SchedulerURL, "/")
	if schedulerURL == "" {
		return errors.New("cluster.scheduler_url is required (use -scheduler-url or config)")
	}

	// Detect the local GPU vendor for model node_selector matching when the
	// operator has not supplied an explicit gpu.vendor label.
	if _, ok := labels["gpu.vendor"]; !ok {
		probe := telemetry.NewCollector(telemetry.Options{
			GPU:             cfg.Telemetry.GPU,
			NvidiaSMIPath:   cfg.Telemetry.NvidiaSMIPath,
			AMDGPUSysfsRoot: cfg.Telemetry.AMDGPUSysfsRoot,
			MeminfoPath:     cfg.Telemetry.MeminfoPath,
		})
		probeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if snap, err := probe.Collect(probeCtx); err == nil && snap.GPUAvailable && snap.GPUVendor != "" {
			labels["gpu.vendor"] = snap.GPUVendor
			if snap.GPUVendor == "mixed" {
				for _, g := range snap.GPUs {
					switch g.Vendor {
					case "nvidia":
						labels["gpu.nvidia"] = "true"
					case "amd":
						labels["gpu.amd"] = "true"
					}
				}
			}
		}
		cancel()
	}

	// Filter model configs to those matching this node's labels.
	localModels := make([]config.ModelConfig, 0, len(cfg.Models))
	for _, m := range cfg.Models {
		if selectorMatches(labels, m.NodeSelector) {
			localModels = append(localModels, m)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownOTel, err := obs.InitOTel(ctx, obs.OTelOptions{
		ServiceName: cfg.Observability.ServiceName + "-node-agent",
		Endpoint:    cfg.Observability.OTLPEndpoint,
		Headers:     cfg.Observability.OTLPHeaders,
	})
	if err != nil {
		return fmt.Errorf("init opentelemetry: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownOTel(shutdownCtx)
	}()

	application, err := app.Build(ctx, cfg, logger, localModels)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = application.Close(closeCtx)
	}()
	application.Start(ctx)

	ln, err := net.Listen("tcp", cfg.Cluster.AgentListenAddr)
	if err != nil {
		return fmt.Errorf("agent listen %s: %w", cfg.Cluster.AgentListenAddr, err)
	}
	advertiseURL := cfg.Cluster.AdvertiseURL
	if advertiseURL == "" {
		if podIP := os.Getenv("POD_IP"); podIP != "" {
			advertiseURL = fmt.Sprintf("http://%s:%d", podIP, ln.Addr().(*net.TCPAddr).Port)
		} else {
			host := nodeID
			if h, err := os.Hostname(); err == nil && h != "" {
				host = h
			}
			advertiseURL = fmt.Sprintf("http://%s:%d", host, ln.Addr().(*net.TCPAddr).Port)
		}
	}
	advertiseURL = strings.TrimRight(advertiseURL, "/")

	srv := &http.Server{
		Handler:           application.Handler,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Duration(),
	}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	logger.Info("starting vramsched node-agent",
		"node_id", nodeID,
		"listen_addr", ln.Addr().String(),
		"advertise_url", advertiseURL,
		"scheduler_url", schedulerURL,
		"models", application.Manager.ModelIDs(),
	)

	hbEvery := cfg.Cluster.HeartbeatInterval.Duration()
	trigger := make(chan struct{}, 1)
	application.Manager.SetOnStateChange(func(modelID string, from, to driver.State) {
		select {
		case trigger <- struct{}{}:
		default:
		}
	})
	clusterToken := ""
	if cfg.Cluster.AuthTokenEnv != "" {
		clusterToken = strings.TrimSpace(os.Getenv(cfg.Cluster.AuthTokenEnv))
	}
	go heartbeatLoop(ctx, application, schedulerURL, cluster.Node{
		NodeID:   nodeID,
		Labels:   labels,
		Endpoint: advertiseURL,
	}, hbEvery, clusterToken, trigger, logger)

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("agent http server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	logger.Info("shutting down node-agent")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout.Duration())
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	return nil
}

func heartbeatLoop(ctx context.Context, application *app.App, schedulerURL string, base cluster.Node, every time.Duration, clusterToken string, trigger <-chan struct{}, logger *slog.Logger) {
	if every <= 0 {
		every = 10 * time.Second
	}
	client := &http.Client{Timeout: 5 * time.Second}
	send := func() {
		payload := base
		payload.LastHeartbeat = time.Time{}
		if application.Collector != nil {
			tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			snap, err := application.Collector.Collect(tctx)
			cancel()
			if err == nil {
				payload.GPUAvailable = snap.GPUAvailable
				payload.GPUVendor = snap.GPUVendor
				payload.VRAMTotalMB = snap.VRAMTotalMB
				payload.VRAMUsedMB = snap.VRAMUsedMB
				payload.VRAMFreeMB = snap.VRAMFreeMB
				payload.GPUs = snap.GPUs
				payload.MemTotalMB = snap.MemTotalMB
				payload.MemAvailableMB = snap.MemAvailableMB
			} else {
				logger.Debug("telemetry collect failed", "error", err)
			}
		}
		payload.Models = make(map[string]string)
		payload.Queued = make(map[string]int)
		for _, ms := range application.Manager.Snapshots() {
			payload.Models[ms.ID] = string(ms.State)
			if ms.Queued > 0 {
				payload.Queued[ms.ID] = ms.Queued
			}
		}
		if application.Leases != nil {
			payload.ActiveLeases = application.Leases.Count()
			payload.ReservedVRAMMB = application.Leases.ReservedVRAMMB()
			payload.GPULeaseReservedMB = application.Leases.ReservedVRAMByGPU()
		}
		data, err := json.Marshal(payload)
		if err != nil {
			logger.Warn("encode heartbeat failed", "error", err)
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, schedulerURL+"/api/v1/nodes/heartbeat", bytes.NewReader(data))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if clusterToken != "" {
			req.Header.Set("Authorization", "Bearer "+clusterToken)
		}
		resp, err := client.Do(req)
		if err != nil {
			logger.Warn("heartbeat failed", "error", err)
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			logger.Warn("heartbeat rejected", "status", resp.StatusCode)
			return
		}
		logger.Debug("heartbeat sent", "node_id", payload.NodeID)
	}

	// Send immediately on startup, then on the interval or state changes.
	send()
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			send()
		case <-trigger:
			// Debounce rapid state-transition bursts into a single push.
			debounce := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				debounce.Stop()
				return
			case <-debounce.C:
			}
			for {
				select {
				case <-trigger:
					continue
				default:
				}
				break
			}
			send()
		}
	}
}

func selectorMatches(labels, selector map[string]string) bool {
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func parseLabels(raw string) (map[string]string, error) {
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return nil, fmt.Errorf("invalid label pair %q (want key=value)", pair)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}
