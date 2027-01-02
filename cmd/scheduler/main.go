// Command vramsched runs the VRAM-aware LLM scheduling gateway.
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
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/bismigel/vramsched/internal/app"
	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/doctor"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/telemetry"
)

var version = "dev"
var commit = "none"

type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("exit %d", e.code)
	}
	return e.err.Error()
}

func (e *exitError) Unwrap() error { return e.err }

func main() {
	if err := run(os.Args[1:]); err != nil {
		var ee *exitError
		if errors.As(err, &ee) {
			if ee.err != nil {
				fmt.Fprintf(os.Stderr, "vramsched: %v\n", ee.err)
			}
			os.Exit(ee.code)
		}
		fmt.Fprintf(os.Stderr, "vramsched: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		printUsage()
		return &exitError{code: 2, err: errors.New("subcommand required")}
	}
	switch args[0] {
	case "version", "--version", "-v":
		fmt.Fprintln(os.Stdout, versionString())
		return nil
	case "init":
		return runInit(args[1:])
	case "serve":
		return runServe(args[1:])
	case "doctor":
		return runDoctor(args[1:])
	case "status":
		return runStatus(args[1:])
	case "lease":
		return runLease(args[1:])
	case "model":
		return runModel(args[1:])
	case "mode":
		return runMode(args[1:])
	case "help", "-h", "--help":
		printUsage()
		return nil
	default:
		printUsage()
		return &exitError{code: 2, err: fmt.Errorf("unknown subcommand %q", args[0])}
	}
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `vramsched - VRAM-aware local LLM scheduler and model-swapping gateway

Usage:
  vramsched version
  vramsched init   [-o config.yaml] [--force]
  vramsched serve  --config config.yaml [--log-level info]
  vramsched serve  --demo [--log-level info]
  vramsched doctor --config config.yaml
  vramsched status [--scheduler http://127.0.0.1:8080] [--token TOKEN]
                   [--watch] [--interval 1s]
  vramsched model  [--scheduler URL] [--token TOKEN] [--level 1|2] <wake|sleep|unload> <model-name>
  vramsched mode   [--scheduler URL] [--token TOKEN] list | status <mode> | set <mode> <option>
  vramsched lease  --vram 18000 [--gpu 0] [--ttl 10m] [--acquire-timeout 5m]
                   [--holder job] [--priority batch] [--token TOKEN]
                   [--node-selector key=val,key=val] -- <command...>
`)
}

func newLogger(levelText string) (*slog.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(levelText)); err != nil {
		return nil, fmt.Errorf("invalid -log-level %q: %w", levelText, err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)
	return logger, nil
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	configPath := fs.String("config", "config.example.yaml", "path to YAML configuration")
	demo := fs.Bool("demo", false, "run the built-in two-model demo without a config file")
	logLevel := fs.String("log-level", "info", "log level (debug, info, warn, error)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	configSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "config" {
			configSet = true
		}
	})
	if *demo && configSet {
		return &exitError{code: 2, err: errors.New("--demo and --config are mutually exclusive")}
	}
	logger, err := newLogger(*logLevel)
	if err != nil {
		return err
	}
	var cfg *config.Config
	if *demo {
		cfg = config.DemoConfig()
	} else {
		cfg, err = config.Load(*configPath)
		if err != nil {
			return err
		}
	}

	baseCtx := context.Background()
	shutdownOTel, err := obs.InitOTel(baseCtx, obs.OTelOptions{
		ServiceName: cfg.Observability.ServiceName,
		Endpoint:    cfg.Observability.OTLPEndpoint,
		Headers:     cfg.Observability.OTLPHeaders,
	})
	if err != nil {
		return fmt.Errorf("init opentelemetry: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownOTel(ctx); err != nil {
			logger.Warn("otel shutdown failed", "error", err)
		}
	}()

	application, err := app.Build(baseCtx, cfg, logger, nil)
	if err != nil {
		return err
	}
	application.SetReloadSource(*configPath, cfg.Demo)

	ctx, stop := signal.NotifyContext(baseCtx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	defer signal.Stop(sighup)
	go handleSIGHUPReloads(ctx, sighup, application, logger)
	if configWatchEnabled(cfg, *configPath) {
		go watchConfig(
			ctx,
			*configPath,
			application,
			logger,
			cfg.Server.ConfigWatchInterval.Duration(),
			500*time.Millisecond,
			5*time.Second,
		)
	}
	application.Start(ctx)

	srv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           application.Handler,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Duration(),
	}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	if *demo {
		printDemoBanner(os.Stdout, cfg)
	}

	names := application.Manager.ModelIDs()
	logger.Info("starting vramsched",
		"listen_addr", cfg.Server.ListenAddr,
		"service_name", cfg.Observability.ServiceName,
		"models", names,
		"otel_enabled", cfg.Observability.OTLPEndpoint != "",
	)

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout.Duration())
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown failed", "error", err)
	}
	// Use a fresh timeout for driver shutdown so slow SSE draining cannot
	// consume the whole budget and force immediate SIGKILL of engines.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout.Duration())
	defer closeCancel()
	if err := application.Close(closeCtx); err != nil {
		logger.Error("application close failed", "error", err)
	}
	return <-errCh
}

type reloader interface {
	Reload(context.Context) (*app.ReloadResult, error)
}

// handleSIGHUPReloads runs the SIGHUP reload loop on a dedicated signal
// channel. SIGHUP never shuts the daemon down; it reloads the startup config
// and logs either the summary or the named conflicts from a background context.
func handleSIGHUPReloads(ctx context.Context, ch <-chan os.Signal, r reloader, logger *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			reloadAndLog(r, logger)
		}
	}
}

// reloadAndLog invokes the existing reload path and gives SIGHUP and the
// config-file watcher identical success and rejection logging.
func reloadAndLog(r reloader, logger *slog.Logger) {
	res, err := r.Reload(context.Background())
	if err != nil {
		var conflicts *app.ErrReloadConflicts
		if errors.As(err, &conflicts) {
			logger.Warn("config reload rejected", "error", err, "conflicts", conflicts.Conflicts)
		} else {
			logger.Warn("config reload rejected", "error", err)
		}
		return
	}
	if res == nil {
		res = &app.ReloadResult{Reloaded: true}
	}
	logger.Info("config reloaded",
		"added", res.Added,
		"removed", res.Removed,
		"updated", res.Updated,
		"unchanged", res.Unchanged,
	)
}

func versionString() string {
	return fmt.Sprintf("vramsched %s (%s) %s", version, commit, runtime.Version())
}

func displayBaseURL(listenAddr string) string {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "http://" + listenAddr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

func printDemoBanner(w io.Writer, cfg *config.Config) {
	base := displayBaseURL(cfg.Server.ListenAddr)
	names := make([]string, 0, len(cfg.Models))
	for _, m := range cfg.Models {
		names = append(names, m.Name)
	}
	modelName := "demo-small"
	if len(names) > 0 {
		modelName = names[0]
	}
	fmt.Fprintf(w, "vramsched demo mode: %d mock models (%s), mode \"demo\" (alias local-demo)\n", len(names), strings.Join(names, ", "))
	fmt.Fprintf(w, "  UI:      %s/ui\n", base)
	fmt.Fprintf(w, "  Status:  %s/status\n", base)
	fmt.Fprintf(w, "  Try:     curl -N %s/v1/chat/completions -H 'Content-Type: application/json' \\\n", base)
	fmt.Fprintf(w, "             -d '{\"model\":\"%s\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}'\n", modelName)
}

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	var output string
	fs.StringVar(&output, "o", "", "output path (default config.yaml)")
	fs.StringVar(&output, "output", "", "output path (default config.yaml)")
	force := fs.Bool("force", false, "overwrite an existing output file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if output == "" {
		output = "config.yaml"
	}
	if err := checkInitOverwrite(output, *force); err != nil {
		return err
	}

	probe := config.ProbeResult{}
	collector := telemetry.NewCollector(telemetry.Options{GPU: "auto"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	snap, err := collector.Collect(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "WARNING: hardware probe failed: %v; continuing in GPU-less mode\n", err)
	} else {
		probe.MemAvailableMB = snap.MemAvailableMB
		probe.MemTotalMB = snap.MemTotalMB
		for _, g := range snap.GPUs {
			probe.GPUs = append(probe.GPUs, config.GPUInfo{Index: g.Index, Name: g.Name, TotalMB: g.VRAMTotalMB})
		}
	}

	data, err := config.Generate(probe)
	if err != nil {
		return fmt.Errorf("generate config: %w", err)
	}
	if _, err := config.Parse(data); err != nil {
		return fmt.Errorf("generated config failed validation: %w", err)
	}
	if err := os.WriteFile(output, data, 0644); err != nil {
		return err
	}
	printInitSummary(os.Stdout, probe, output)
	return nil
}

func checkInitOverwrite(path string, force bool) error {
	_, err := os.Stat(path)
	if err == nil {
		if force {
			return nil
		}
		return &exitError{code: 1, err: fmt.Errorf("%s already exists; use --force to overwrite", path)}
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func printInitSummary(w io.Writer, probe config.ProbeResult, output string) {
	if len(probe.GPUs) == 0 {
		fmt.Fprintln(w, "No GPUs detected (GPU-less mode).")
	} else {
		fmt.Fprintf(w, "Detected %d GPU(s):\n", len(probe.GPUs))
		for _, g := range probe.GPUs {
			name := g.Name
			if name == "" {
				name = "GPU"
			}
			fmt.Fprintf(w, "  [%d] %-18s %d MB total → mock-gpu%d budget %d MB\n",
				g.Index, name, g.TotalMB, g.Index, config.BudgetMB(g.TotalMB))
		}
	}
	fmt.Fprintf(w, "  Host RAM: MemAvailable %d MB / %d MB\n", probe.MemAvailableMB, probe.MemTotalMB)
	modelCount := len(probe.GPUs)
	if modelCount == 0 {
		modelCount = 1
	}
	word := "models"
	if modelCount == 1 {
		word = "model"
	}
	fmt.Fprintf(w, "Wrote %s (%d mock %s, commented engine examples). Next: vramsched doctor --config %s\n",
		output, modelCount, word, output)
}

func runDoctor(args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	configPath := fs.String("config", "config.example.yaml", "path to YAML configuration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	report := doctor.Run(ctx, *configPath)
	report.Print(os.Stdout)
	if report.Failed() {
		return &exitError{code: 1, err: errors.New("doctor: one or more checks failed")}
	}
	return nil
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	schedulerURL := fs.String("scheduler", envOr("VRAMSCHED_URL", "http://127.0.0.1:8080"), "scheduler base URL")
	timeout := fs.Duration("timeout", 10*time.Second, "HTTP timeout")
	token := fs.String("token", envOr("VRAMSCHED_ADMIN_TOKEN", ""), "admin bearer token")
	watch := fs.Bool("watch", false, "poll status and redraw continuously")
	interval := fs.Duration("interval", time.Second, "poll interval for --watch (minimum 100ms)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *interval < 100*time.Millisecond {
		return &exitError{code: 2, err: fmt.Errorf("--interval must be at least 100ms (got %s)", *interval)}
	}
	client := &http.Client{Timeout: *timeout}
	if *watch {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		base := strings.TrimRight(*schedulerURL, "/")
		tty := stdoutIsTTY()
		color := tty && os.Getenv("NO_COLOR") == ""
		if err := watchLoop(ctx, os.Stdout, base, *token, client, *interval, tty, color); err != nil {
			return err
		}
		if ctx.Err() != nil {
			fmt.Fprintln(os.Stdout)
		}
		return nil
	}
	req, err := http.NewRequest(http.MethodGet, strings.TrimRight(*schedulerURL, "/")+"/status", nil)
	if err != nil {
		return err
	}
	if *token != "" {
		req.Header.Set("Authorization", "Bearer "+*token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("fetch /status: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("fetch /status: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, body, "", "  "); err != nil {
		_, _ = os.Stdout.Write(body)
		return nil
	}
	fmt.Fprintln(os.Stdout, pretty.String())
	return nil
}

func runLease(args []string) error {
	// Split flags from the wrapped command at "--".
	flagArgs := args
	var command []string
	for i, a := range args {
		if a == "--" {
			flagArgs = args[:i]
			command = args[i+1:]
			break
		}
	}
	fs := flag.NewFlagSet("lease", flag.ContinueOnError)
	schedulerURL := fs.String("scheduler", envOr("VRAMSCHED_URL", "http://127.0.0.1:8080"), "scheduler base URL")
	vram := fs.Int64("vram", 0, "VRAM to reserve in MiB (required)")
	gpu := fs.String("gpu", "", "GPU target: index, comma indices, UUID, name:SUBSTR, or auto")
	ttlText := fs.String("ttl", "5m", "lease TTL duration (e.g. 5m)")
	acquireTimeout := fs.Duration("acquire-timeout", 5*time.Minute, "timeout waiting for lease admission")
	holder := fs.String("holder", "", "lease holder name (defaults to wrapped command)")
	priority := fs.String("priority", "batch", "lease priority: interactive, api, batch")
	nodeSelector := fs.String("node-selector", "", "comma-separated key=value node selector")
	token := fs.String("token", envOr("VRAMSCHED_ADMIN_TOKEN", ""), "admin bearer token")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if *vram <= 0 {
		return &exitError{code: 2, err: errors.New("-vram must be > 0")}
	}
	if *acquireTimeout <= 0 {
		return &exitError{code: 2, err: errors.New("-acquire-timeout must be > 0")}
	}
	ttl, err := time.ParseDuration(*ttlText)
	if err != nil || ttl <= 0 {
		return &exitError{code: 2, err: fmt.Errorf("invalid -ttl %q", *ttlText)}
	}
	selector, err := parseSelector(*nodeSelector)
	if err != nil {
		return &exitError{code: 2, err: err}
	}
	holderName := *holder
	if holderName == "" && len(command) > 0 {
		holderName = command[0]
	}
	if holderName == "" {
		holderName = "cli"
	}
	base := strings.TrimRight(*schedulerURL, "/")
	acquireClient := &http.Client{Timeout: *acquireTimeout}
	client := &http.Client{Timeout: 10 * time.Second}

	createBody := map[string]any{
		"vram_mb":  *vram,
		"ttl":      ttl.String(),
		"holder":   holderName,
		"priority": *priority,
	}
	if g := strings.TrimSpace(*gpu); g != "" {
		createBody["gpu"] = g
	}
	if len(selector) > 0 {
		createBody["node_selector"] = selector
	}
	data, _ := json.Marshal(createBody)
	createReq, err := http.NewRequest(http.MethodPost, base+"/v1/leases", bytes.NewReader(data))
	if err != nil {
		return err
	}
	createReq.Header.Set("Content-Type", "application/json")
	if *token != "" {
		createReq.Header.Set("Authorization", "Bearer "+*token)
	}
	resp, err := acquireClient.Do(createReq)
	if err != nil {
		return fmt.Errorf("acquire lease: %w", err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("acquire lease: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var leaseInfo struct {
		ID        string    `json:"id"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(body, &leaseInfo); err != nil {
		return fmt.Errorf("decode lease response: %w", err)
	}
	fmt.Fprintf(os.Stderr, "lease %s acquired: vram=%dMB ttl=%s expires=%s\n",
		leaseInfo.ID, *vram, ttl, leaseInfo.ExpiresAt.Format(time.RFC3339))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Release the lease on exit, even if the wrapped command fails.
	defer func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(delCtx, http.MethodDelete, base+"/v1/leases/"+leaseInfo.ID, nil)
		if *token != "" {
			req.Header.Set("Authorization", "Bearer "+*token)
		}
		if resp, err := client.Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()

	// Heartbeat renew at one third of TTL.
	renewEvery := ttl / 3
	if renewEvery < time.Second {
		renewEvery = time.Second
	}
	renewDone := make(chan struct{})
	defer close(renewDone)
	go func() {
		ticker := time.NewTicker(renewEvery)
		defer ticker.Stop()
		for {
			select {
			case <-renewDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				renews := map[string]any{"ttl": ttl.String()}
				payload, _ := json.Marshal(renews)
				req, err := http.NewRequestWithContext(ctx, http.MethodPost,
					base+"/v1/leases/"+leaseInfo.ID+"/renew", bytes.NewReader(payload))
				if err != nil {
					continue
				}
				req.Header.Set("Content-Type", "application/json")
				if *token != "" {
					req.Header.Set("Authorization", "Bearer "+*token)
				}
				rresp, err := client.Do(req)
				if err != nil {
					fmt.Fprintf(os.Stderr, "lease renew failed: %v\n", err)
					continue
				}
				_, _ = io.Copy(io.Discard, rresp.Body)
				rresp.Body.Close()
				if rresp.StatusCode == http.StatusNotFound {
					fmt.Fprintf(os.Stderr, "WARNING: lease %s lost on scheduler (HTTP 404); reservation is no longer held\n", leaseInfo.ID)
				} else if rresp.StatusCode < 200 || rresp.StatusCode >= 300 {
					fmt.Fprintf(os.Stderr, "lease renew returned HTTP %d\n", rresp.StatusCode)
				}
			}
		}
	}()

	if len(command) == 0 {
		<-ctx.Done()
		return nil
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err = cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return &exitError{code: exitErr.ExitCode(), err: nil}
		}
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("run wrapped command: %w", err)
	}
	return nil
}

func runMode(args []string) error {
	fs := flag.NewFlagSet("mode", flag.ContinueOnError)
	schedulerURL := fs.String("scheduler", envOr("VRAMSCHED_URL", "http://127.0.0.1:8080"), "scheduler base URL")
	token := fs.String("token", envOr("VRAMSCHED_ADMIN_TOKEN", ""), "admin bearer token")
	if err := fs.Parse(reorderModelArgs(args)); err != nil {
		return err
	}
	pos := fs.Args()
	base := strings.TrimRight(*schedulerURL, "/")

	method := http.MethodGet
	path := "/api/v1/modes"
	var body []byte
	var timeout = 15 * time.Second
	switch {
	case len(pos) == 0 || (len(pos) == 1 && pos[0] == "list"):
		// list modes
	case len(pos) == 1:
		path = "/api/v1/modes/" + url.PathEscape(pos[0])
	case len(pos) == 2 && pos[0] == "status":
		path = "/api/v1/modes/" + url.PathEscape(pos[1])
	case len(pos) == 3 && pos[0] == "set":
		method = http.MethodPost
		path = "/api/v1/modes/" + url.PathEscape(pos[1])
		body = []byte(fmt.Sprintf(`{"option":%q}`, pos[2]))
		timeout = 5 * time.Minute
	case len(pos) == 2:
		method = http.MethodPost
		path = "/api/v1/modes/" + url.PathEscape(pos[0])
		body = []byte(fmt.Sprintf(`{"option":%q}`, pos[1]))
		timeout = 5 * time.Minute
	default:
		return &exitError{code: 2, err: errors.New("usage: vramsched mode [flags] list | status <mode> | set <mode> <option|off>")}
	}

	req, err := http.NewRequest(method, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if *token != "" {
		req.Header.Set("Authorization", "Bearer "+*token)
	}
	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("mode request: %w", err)
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("mode request: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, respBody, "", "  "); err != nil {
		_, _ = os.Stdout.Write(respBody)
		return nil
	}
	fmt.Fprintln(os.Stdout, pretty.String())
	return nil
}

func reorderModelArgs(args []string) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "-") {
			pos = append(pos, a)
			continue
		}
		name := strings.TrimLeft(a, "-")
		if !strings.Contains(name, "=") {
			switch name {
			case "scheduler", "token", "level":
				flags = append(flags, a)
				if i+1 < len(args) {
					i++
					flags = append(flags, args[i])
				}
				continue
			}
		}
		flags = append(flags, a)
	}
	return append(flags, pos...)
}

func runModel(args []string) error {
	fs := flag.NewFlagSet("model", flag.ContinueOnError)
	schedulerURL := fs.String("scheduler", envOr("VRAMSCHED_URL", "http://127.0.0.1:8080"), "scheduler base URL")
	token := fs.String("token", envOr("VRAMSCHED_ADMIN_TOKEN", ""), "admin bearer token")
	level := fs.Int("level", 1, "sleep level (1 or 2) for the sleep action")
	if err := fs.Parse(reorderModelArgs(args)); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) != 2 {
		return &exitError{code: 2, err: errors.New("usage: vramsched model [flags] <wake|sleep|unload> <model-name>")}
	}
	action, modelName := pos[0], pos[1]
	var body []byte
	switch action {
	case "wake", "unload":
	case "sleep":
		if *level != 1 && *level != 2 {
			return &exitError{code: 2, err: errors.New("-level must be 1 or 2")}
		}
		body = []byte(fmt.Sprintf(`{"level":%d}`, *level))
	default:
		return &exitError{code: 2, err: fmt.Errorf("unknown model action %q (want wake, sleep, or unload)", action)}
	}
	base := strings.TrimRight(*schedulerURL, "/")
	target := base + "/api/v1/models/" + url.PathEscape(modelName) + "/" + action
	req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if *token != "" {
		req.Header.Set("Authorization", "Bearer "+*token)
	}
	client := &http.Client{Timeout: 5 * time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("model %s: %w", action, err)
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("model %s: HTTP %d: %s", action, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, respBody, "", "  "); err != nil {
		_, _ = os.Stdout.Write(respBody)
		return nil
	}
	fmt.Fprintln(os.Stdout, pretty.String())
	return nil
}

func parseSelector(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return nil, fmt.Errorf("invalid node selector pair %q (want key=value)", pair)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
