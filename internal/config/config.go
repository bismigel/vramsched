// Package config loads and strictly validates the vramsched YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// EngineType identifies the lifecycle driver backing a model.
type EngineType string

const (
	EngineMock      EngineType = "mock"
	EngineVLLMSleep EngineType = "vllm_sleep"
	EngineProcess   EngineType = "process"
	EnginePinned    EngineType = "pinned"
	EngineK8sPod    EngineType = "k8s_pod"
)

// Duration is a time.Duration that unmarshals from Go duration strings (e.g. "250ms", "5m").
// It records whether the field was present in YAML so that an explicit "0s" is
// distinguished from an omitted field and can be rejected by validation.
type Duration struct {
	v   time.Duration
	set bool
}

// NewDuration wraps d as a Duration.
func NewDuration(d time.Duration) Duration { return Duration{v: d} }

// Duration returns the underlying time.Duration.
func (d Duration) Duration() time.Duration { return d.v }

// String implements fmt.Stringer.
func (d Duration) String() string { return d.v.String() }

// IsSet reports whether the duration was explicitly present in YAML.
func (d Duration) IsSet() bool { return d.set }

// UnmarshalYAML parses a scalar YAML string with time.ParseDuration.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("duration must be a scalar string")
	}
	if node.Value == "" {
		return fmt.Errorf("duration must not be empty")
	}
	v, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", node.Value, err)
	}
	*d = Duration{v: v, set: true}
	return nil
}

// MarshalYAML renders the duration as a Go duration string.
func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

// Config is the top-level vramsched configuration.
type Config struct {
	Server        ServerConfig           `yaml:"server"`
	Observability ObservabilityConfig    `yaml:"observability"`
	Telemetry     TelemetryConfig        `yaml:"telemetry"`
	Scheduler     SchedulerConfig        `yaml:"scheduler"`
	Cluster       ClusterConfig          `yaml:"cluster"`
	Jobs          *JobsConfig            `yaml:"jobs,omitempty"`
	Templates     map[string]ModelConfig `yaml:"templates"`
	Models        []ModelConfig          `yaml:"models"`
	Modes         map[string]ModeConfig  `yaml:"modes"`
	Routes        map[string]RouteConfig `yaml:"routes"`
	// Demo marks an in-memory demo configuration injected by serve --demo.
	// It is intentionally not representable in YAML; a demo: key is rejected.
	Demo bool `yaml:"-"`
}

// ModeConfig describes a switchable set of mutually exclusive models (for
// example qwen vs glimmer on one GPU) exposed under a stable alias.
type ModeConfig struct {
	Alias    string            `yaml:"alias"`
	Default  string            `yaml:"default"`
	Options  map[string]string `yaml:"options"`
	KeepWarm *bool             `yaml:"keep_warm"`
	AutoWake *bool             `yaml:"auto_wake"`
}

// KeepWarmEnabled reports whether the mode's active model should be exempt from
// idle-TTL eviction (defaults to true).
func (m ModeConfig) KeepWarmEnabled() bool {
	if m.KeepWarm == nil {
		return true
	}
	return *m.KeepWarm
}

// AutoWakeEnabled reports whether the mode's active option should be woken
// automatically on scheduler startup (defaults to false).
func (m ModeConfig) AutoWakeEnabled() bool {
	if m.AutoWake == nil {
		return false
	}
	return *m.AutoWake
}

// AuthConfig names environment variables holding optional bearer tokens.
// Literal secrets belong in environment variables, never in YAML.
type AuthConfig struct {
	APIKeysEnv    string `yaml:"api_keys_env"`
	AdminTokenEnv string `yaml:"admin_token_env"`
}

// ServerConfig configures the HTTP listener.
type ServerConfig struct {
	ListenAddr             string     `yaml:"listen_addr"`
	ReadHeaderTimeout      Duration   `yaml:"read_header_timeout"`
	ShutdownTimeout        Duration   `yaml:"shutdown_timeout"`
	MaxJSONBodyMB          int64      `yaml:"max_json_body_mb"`
	MaxMultipartBodyMB     int64      `yaml:"max_multipart_body_mb"`
	SSEKeepaliveInterval   Duration   `yaml:"sse_keepalive_interval"`
	ConfigWatch            bool       `yaml:"config_watch"`
	ConfigWatchInterval    Duration   `yaml:"config_watch_interval"`
	HideInactiveModeModels bool       `yaml:"hide_inactive_mode_models"`
	Auth                   AuthConfig `yaml:"auth"`
}

// ObservabilityConfig configures logs, metrics, and trace export.
type ObservabilityConfig struct {
	ServiceName  string            `yaml:"service_name"`
	OTLPEndpoint string            `yaml:"otlp_endpoint"`
	OTLPHeaders  map[string]string `yaml:"otlp_headers"`
	MetricsPath  string            `yaml:"metrics_path"`
}

// TelemetryConfig configures GPU and host memory collectors.
type TelemetryConfig struct {
	// GPU selects the collector: auto, nvidia, amd, or none.
	GPU             string `yaml:"gpu"`
	NvidiaSMIPath   string `yaml:"nvidia_smi_path"`
	AMDGPUSysfsRoot string `yaml:"amd_gpu_sysfs_root"`
	MeminfoPath     string `yaml:"meminfo_path"`
	// RequireTelemetry makes admission fail closed when GPU telemetry is unavailable.
	RequireTelemetry bool `yaml:"require_telemetry"`
	// CacheTTL coalesces repeated telemetry polls.
	CacheTTL Duration `yaml:"cache_ttl"`
}

// SchedulerConfig configures eviction, sweeping, and leases.
type SchedulerConfig struct {
	SweepInterval          Duration `yaml:"sweep_interval"`
	EvictionPollInterval   Duration `yaml:"eviction_poll_interval"`
	EvictionReleaseTimeout Duration `yaml:"eviction_release_timeout"`
	SafetyMarginMB         int64    `yaml:"safety_margin_mb"`
	RAMBufferMB            int64    `yaml:"ram_buffer_mb"`
	DefaultLeaseTTL        Duration `yaml:"default_lease_ttl"`
	MaxLeaseTTL            Duration `yaml:"max_lease_ttl"`
	LeaseSweepInterval     Duration `yaml:"lease_sweep_interval"`
	MinActiveDuration      Duration `yaml:"min_active_duration"`
	CancelOrphanWakes      *bool    `yaml:"cancel_orphan_wakes"`
	MaxQueueDepth          int      `yaml:"max_queue_depth"`
	ModeStateFile          string   `yaml:"mode_state_file"`
}

// CancelOrphanWakesEnabled reports whether orphan wakes should be aborted when
// all waiters cancel (defaults to true).
func (s SchedulerConfig) CancelOrphanWakesEnabled() bool {
	if s.CancelOrphanWakes == nil {
		return true
	}
	return *s.CancelOrphanWakes
}

// ClusterConfig configures the node agent / central scheduler heartbeat link.
type ClusterConfig struct {
	Enabled bool `yaml:"enabled"`
	// CentralOnly disables local model drivers on the central scheduler; node
	// agents own all engines and the scheduler routes by placement scores.
	CentralOnly       bool              `yaml:"central_only"`
	NodeID            string            `yaml:"node_id"`
	NodeLabels        map[string]string `yaml:"node_labels"`
	AgentListenAddr   string            `yaml:"agent_listen_addr"`
	SchedulerURL      string            `yaml:"scheduler_url"`
	AdvertiseURL      string            `yaml:"advertise_url"`
	HeartbeatInterval Duration          `yaml:"heartbeat_interval"`
	NodeTTL           Duration          `yaml:"node_ttl"`
	AuthTokenEnv      string            `yaml:"auth_token_env"`
}

// K8sVolumeMount describes one volume mounted into a spawned k8s_pod engine.
type K8sVolumeMount struct {
	Name      string `yaml:"name"`
	PVCName   string `yaml:"pvc_name"`
	HostPath  string `yaml:"host_path"`
	EmptyDir  bool   `yaml:"empty_dir"`
	MountPath string `yaml:"mount_path"`
	ReadOnly  bool   `yaml:"read_only"`
}

// K8sPodResources declares container resource requests and limits (for example
// cpu, memory, and nvidia.com/gpu).
type K8sPodResources struct {
	Requests map[string]string `yaml:"requests"`
	Limits   map[string]string `yaml:"limits"`
}

// K8sPodResourceClaim references a Kubernetes Dynamic Resource Allocation (DRA)
// ResourceClaim or ResourceClaimTemplate to attach to the pod. Exactly one of
// ResourceClaimName or ResourceClaimTemplateName must be set.
type K8sPodResourceClaim struct {
	// Name is the pod-spec resource claim name (used in pod.spec.resourceClaims[].name).
	Name string `yaml:"name"`
	// ResourceClaimName references an existing ResourceClaim object name.
	ResourceClaimName string `yaml:"resource_claim_name"`
	// ResourceClaimTemplateName references a ResourceClaimTemplate object name.
	ResourceClaimTemplateName string `yaml:"resource_claim_template_name"`
}

// K8sPodConfig configures the native Kubernetes Pod engine driver.
type K8sPodConfig struct {
	Namespace         string                `yaml:"namespace"`
	PodNamePrefix     string                `yaml:"pod_name_prefix"`
	Image             string                `yaml:"image"`
	ImagePullPolicy   string                `yaml:"image_pull_policy"`
	Command           []string              `yaml:"command"`
	Args              []string              `yaml:"args"`
	Env               map[string]string     `yaml:"env"`
	ContainerPort     int                   `yaml:"container_port"`
	RuntimeClass      string                `yaml:"runtime_class"`
	NodeName          string                `yaml:"node_name"`
	ServiceAccount    string                `yaml:"service_account"`
	Kubeconfig        string                `yaml:"kubeconfig"`
	Labels            map[string]string     `yaml:"labels"`
	PriorityClassName string                `yaml:"priority_class_name"`
	VolumeMounts      []K8sVolumeMount      `yaml:"volume_mounts"`
	Resources         *K8sPodResources      `yaml:"resources"`
	ResourceClaims    []K8sPodResourceClaim `yaml:"resource_claims"`
	AdoptRunning      *bool                 `yaml:"adopt_running"`
	GPUEnvVar         string                `yaml:"gpu_env_var"`
	GPUEnvValue       string                `yaml:"gpu_env_value"`
}

// AdoptRunningEnabled reports whether the k8s_pod driver should adopt an
// already-running, healthy pod with the same name instead of deleting and
// recreating it (defaults to true).
func (k K8sPodConfig) AdoptRunningEnabled() bool {
	if k.AdoptRunning == nil {
		return true
	}
	return *k.AdoptRunning
}

// WarmupConfig describes an optional HTTP warmup request executed after
// /health passes and before the model transitions to Active.
type WarmupConfig struct {
	Path    string   `yaml:"path"`
	Method  string   `yaml:"method"`
	Body    string   `yaml:"body"`
	Timeout Duration `yaml:"timeout"`
}

// ModelConfig describes one servable model and its lifecycle driver.
type ModelConfig struct {
	Name                 string            `yaml:"name"`
	Engine               EngineType        `yaml:"engine"`
	Template             string            `yaml:"template"`
	Pinned               bool              `yaml:"pinned"`
	Endpoint             string            `yaml:"endpoint"`
	Command              []string          `yaml:"command"`
	Env                  map[string]string `yaml:"env"`
	VramMB               int64             `yaml:"vram_mb"`
	HostRAMMB            int64             `yaml:"host_ram_mb"`
	IdleTTL              Duration          `yaml:"idle_ttl"`
	SleepL2TTL           Duration          `yaml:"sleep_l2_ttl"`
	StartupTimeout       Duration          `yaml:"startup_timeout"`
	ShutdownTimeout      Duration          `yaml:"shutdown_timeout"`
	HealthPath           string            `yaml:"health_path"`
	NodeSelector         map[string]string `yaml:"node_selector"`
	GPU                  string            `yaml:"gpu"`
	Aliases              []string          `yaml:"aliases"`
	UpstreamModel        string            `yaml:"upstream_model"`
	APIKeyEnv            string            `yaml:"api_key_env"`
	DefaultParams        map[string]any    `yaml:"default_params"`
	Warmup               *WarmupConfig     `yaml:"warmup"`
	ReloadOnUnknownSleep *bool             `yaml:"reload_on_unknown_sleep"`
	Mock                 MockConfig        `yaml:"mock"`
	K8sPod               *K8sPodConfig     `yaml:"k8s_pod"`
}

// ReloadOnUnknownSleepEnabled reports whether waking a sleep-capable server
// with unknown sleep level should reload weights (defaults to true).
func (m ModelConfig) ReloadOnUnknownSleepEnabled() bool {
	if m.ReloadOnUnknownSleep == nil {
		return true
	}
	return *m.ReloadOnUnknownSleep
}

// MockConfig controls the mock driver's simulated lifecycle timings.
type MockConfig struct {
	WakeDelay        Duration `yaml:"wake_delay"`
	SleepDelay       Duration `yaml:"sleep_delay"`
	StreamTokenDelay Duration `yaml:"stream_token_delay"`
}

var envVarNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Load reads, parses, defaults, and validates a YAML config file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("config %q: %w", path, err)
	}
	return cfg, nil
}

// Parse decodes, defaults, and validates a single YAML configuration document.
// Unknown fields and multiple YAML documents are rejected.
func Parse(data []byte) (*Config, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("empty configuration")
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("empty configuration")
		}
		return nil, fmt.Errorf("decode yaml: %w", err)
	}

	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("expected exactly one YAML document")
		}
		return nil, fmt.Errorf("decode trailing yaml: %w", err)
	}

	if err := cfg.resolveTemplates(); err != nil {
		return nil, err
	}

	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Observability.ServiceName == "" {
		c.Observability.ServiceName = "vramsched"
	}
	if c.Observability.MetricsPath == "" {
		c.Observability.MetricsPath = "/metrics"
	}
	if c.Server.ReadHeaderTimeout.Duration() == 0 && !c.Server.ReadHeaderTimeout.IsSet() {
		c.Server.ReadHeaderTimeout = NewDuration(10 * time.Second)
	}
	if !c.Server.ShutdownTimeout.IsSet() {
		c.Server.ShutdownTimeout = NewDuration(15 * time.Second)
	}
	if c.Server.MaxJSONBodyMB == 0 {
		c.Server.MaxJSONBodyMB = 32
	}
	if c.Server.MaxMultipartBodyMB == 0 {
		c.Server.MaxMultipartBodyMB = 256
	}
	if !c.Server.SSEKeepaliveInterval.IsSet() {
		c.Server.SSEKeepaliveInterval = NewDuration(5 * time.Second)
	}
	if !c.Server.ConfigWatchInterval.IsSet() {
		c.Server.ConfigWatchInterval = NewDuration(2 * time.Second)
	}

	if c.Telemetry.GPU == "" {
		c.Telemetry.GPU = "auto"
	}
	if c.Telemetry.NvidiaSMIPath == "" {
		c.Telemetry.NvidiaSMIPath = "nvidia-smi"
	}
	if c.Telemetry.AMDGPUSysfsRoot == "" {
		c.Telemetry.AMDGPUSysfsRoot = "/sys/class/drm"
	}
	if c.Telemetry.MeminfoPath == "" {
		c.Telemetry.MeminfoPath = "/proc/meminfo"
	}
	if !c.Telemetry.CacheTTL.IsSet() {
		c.Telemetry.CacheTTL = NewDuration(250 * time.Millisecond)
	}

	if !c.Scheduler.SweepInterval.IsSet() {
		c.Scheduler.SweepInterval = NewDuration(15 * time.Second)
	}
	if !c.Scheduler.EvictionPollInterval.IsSet() {
		c.Scheduler.EvictionPollInterval = NewDuration(250 * time.Millisecond)
	}
	if !c.Scheduler.EvictionReleaseTimeout.IsSet() {
		c.Scheduler.EvictionReleaseTimeout = NewDuration(15 * time.Second)
	}
	if !c.Scheduler.DefaultLeaseTTL.IsSet() {
		c.Scheduler.DefaultLeaseTTL = NewDuration(5 * time.Minute)
	}
	if !c.Scheduler.MaxLeaseTTL.IsSet() {
		c.Scheduler.MaxLeaseTTL = NewDuration(24 * time.Hour)
	}
	if !c.Scheduler.LeaseSweepInterval.IsSet() {
		c.Scheduler.LeaseSweepInterval = NewDuration(5 * time.Second)
	}
	if !c.Scheduler.MinActiveDuration.IsSet() {
		c.Scheduler.MinActiveDuration = NewDuration(0)
	}
	if c.Scheduler.CancelOrphanWakes == nil {
		t := true
		c.Scheduler.CancelOrphanWakes = &t
	}

	if c.Cluster.AgentListenAddr == "" {
		c.Cluster.AgentListenAddr = ":8090"
	}
	if !c.Cluster.HeartbeatInterval.IsSet() {
		c.Cluster.HeartbeatInterval = NewDuration(10 * time.Second)
	}
	if !c.Cluster.NodeTTL.IsSet() {
		c.Cluster.NodeTTL = NewDuration(30 * time.Second)
	}
	c.Jobs.applyDefaults()

	for i := range c.Models {
		m := &c.Models[i]
		if !m.IdleTTL.IsSet() {
			m.IdleTTL = NewDuration(5 * time.Minute)
		}
		if !m.SleepL2TTL.IsSet() {
			m.SleepL2TTL = m.IdleTTL
		}
		if !m.StartupTimeout.IsSet() {
			m.StartupTimeout = NewDuration(2 * time.Minute)
		}
		if !m.ShutdownTimeout.IsSet() {
			m.ShutdownTimeout = NewDuration(10 * time.Second)
		}
		if m.HealthPath == "" {
			m.HealthPath = "/health"
		}
		if m.HostRAMMB == 0 && (m.Engine == EngineVLLMSleep || m.Engine == EngineMock) {
			m.HostRAMMB = m.VramMB
		}
		if m.Engine == EngineVLLMSleep && m.ReloadOnUnknownSleep == nil {
			t := true
			m.ReloadOnUnknownSleep = &t
		}
		if m.Engine == EngineK8sPod && m.K8sPod != nil {
			if m.K8sPod.Namespace == "" {
				m.K8sPod.Namespace = "default"
			}
			if m.K8sPod.ContainerPort == 0 {
				m.K8sPod.ContainerPort = 8000
			}
			if m.K8sPod.GPUEnvVar == "" {
				m.K8sPod.GPUEnvVar = "NVIDIA_VISIBLE_DEVICES"
			}
			if m.K8sPod.PodNamePrefix == "" {
				m.K8sPod.PodNamePrefix = "vramsched-" + sanitizeDNSName(m.Name)
			}
		}
		if m.Warmup != nil {
			if m.Warmup.Method == "" {
				m.Warmup.Method = "POST"
			}
			if !m.Warmup.Timeout.IsSet() {
				m.Warmup.Timeout = NewDuration(2 * time.Minute)
			}
		}
	}
}

func sanitizeDNSName(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		out = "model"
	}
	if len(out) > 40 {
		out = strings.TrimRight(out[:40], "-")
	}
	return out
}

// Validate checks the configuration for missing, conflicting, or invalid values.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Server.ListenAddr) == "" {
		return errors.New("server.listen_addr is required")
	}
	if c.Server.ReadHeaderTimeout.Duration() < 0 {
		return errors.New("server.read_header_timeout must be >= 0")
	}
	if c.Server.ShutdownTimeout.Duration() <= 0 {
		return errors.New("server.shutdown_timeout must be > 0")
	}
	if c.Server.MaxJSONBodyMB <= 0 {
		return errors.New("server.max_json_body_mb must be > 0")
	}
	if c.Server.MaxMultipartBodyMB <= 0 {
		return errors.New("server.max_multipart_body_mb must be > 0")
	}
	if c.Server.SSEKeepaliveInterval.Duration() < 0 {
		return errors.New("server.sse_keepalive_interval must be >= 0")
	}
	if c.Server.ConfigWatchInterval.IsSet() && c.Server.ConfigWatchInterval.Duration() < 500*time.Millisecond {
		return errors.New("server.config_watch_interval must be >= 500ms")
	}
	if c.Server.Auth.APIKeysEnv != "" && !envVarNameRe.MatchString(c.Server.Auth.APIKeysEnv) {
		return fmt.Errorf("server.auth.api_keys_env %q must be an environment variable name (e.g. VRAMSCHED_API_KEYS)", c.Server.Auth.APIKeysEnv)
	}
	if c.Server.Auth.AdminTokenEnv != "" && !envVarNameRe.MatchString(c.Server.Auth.AdminTokenEnv) {
		return fmt.Errorf("server.auth.admin_token_env %q must be an environment variable name (e.g. VRAMSCHED_ADMIN_TOKEN)", c.Server.Auth.AdminTokenEnv)
	}

	if strings.TrimSpace(c.Observability.ServiceName) == "" {
		return errors.New("observability.service_name must not be empty")
	}
	if !strings.HasPrefix(c.Observability.MetricsPath, "/") || len(c.Observability.MetricsPath) < 2 {
		return fmt.Errorf("observability.metrics_path %q must be an absolute path", c.Observability.MetricsPath)
	}
	if c.Observability.OTLPEndpoint != "" {
		if err := validateHTTPURL(c.Observability.OTLPEndpoint, "observability.otlp_endpoint"); err != nil {
			return err
		}
	}
	for k := range c.Observability.OTLPHeaders {
		if strings.TrimSpace(k) == "" {
			return errors.New("observability.otlp_headers keys must not be empty")
		}
	}

	switch c.Telemetry.GPU {
	case "auto", "nvidia", "amd", "none":
	default:
		return fmt.Errorf("telemetry.gpu %q must be auto, nvidia, amd, or none", c.Telemetry.GPU)
	}
	if strings.TrimSpace(c.Telemetry.NvidiaSMIPath) == "" {
		return errors.New("telemetry.nvidia_smi_path must not be empty")
	}
	if strings.TrimSpace(c.Telemetry.AMDGPUSysfsRoot) == "" {
		return errors.New("telemetry.amd_gpu_sysfs_root must not be empty")
	}
	if strings.TrimSpace(c.Telemetry.MeminfoPath) == "" {
		return errors.New("telemetry.meminfo_path must not be empty")
	}
	if c.Telemetry.CacheTTL.Duration() < 0 {
		return errors.New("telemetry.cache_ttl must be >= 0")
	}

	if c.Scheduler.SweepInterval.Duration() <= 0 {
		return errors.New("scheduler.sweep_interval must be > 0")
	}
	if c.Scheduler.EvictionPollInterval.Duration() <= 0 {
		return errors.New("scheduler.eviction_poll_interval must be > 0")
	}
	if c.Scheduler.EvictionReleaseTimeout.Duration() <= 0 {
		return errors.New("scheduler.eviction_release_timeout must be > 0")
	}
	if c.Scheduler.SafetyMarginMB < 0 {
		return errors.New("scheduler.safety_margin_mb must be >= 0")
	}
	if c.Scheduler.RAMBufferMB < 0 {
		return errors.New("scheduler.ram_buffer_mb must be >= 0")
	}
	if c.Scheduler.DefaultLeaseTTL.Duration() <= 0 {
		return errors.New("scheduler.default_lease_ttl must be > 0")
	}
	if c.Scheduler.MaxLeaseTTL.Duration() <= 0 {
		return errors.New("scheduler.max_lease_ttl must be > 0")
	}
	if c.Scheduler.MaxLeaseTTL.Duration() < c.Scheduler.DefaultLeaseTTL.Duration() {
		return errors.New("scheduler.max_lease_ttl must be >= scheduler.default_lease_ttl")
	}
	if c.Scheduler.LeaseSweepInterval.Duration() <= 0 {
		return errors.New("scheduler.lease_sweep_interval must be > 0")
	}
	if c.Scheduler.MinActiveDuration.Duration() < 0 {
		return errors.New("scheduler.min_active_duration must be >= 0")
	}
	if c.Scheduler.MaxQueueDepth < 0 {
		return errors.New("scheduler.max_queue_depth must be >= 0")
	}

	if c.Cluster.SchedulerURL != "" {
		if err := validateHTTPURL(c.Cluster.SchedulerURL, "cluster.scheduler_url"); err != nil {
			return err
		}
	}
	if c.Cluster.AdvertiseURL != "" {
		if err := validateHTTPURL(c.Cluster.AdvertiseURL, "cluster.advertise_url"); err != nil {
			return err
		}
	}
	if strings.TrimSpace(c.Cluster.AgentListenAddr) == "" {
		return errors.New("cluster.agent_listen_addr must not be empty")
	}
	if c.Cluster.HeartbeatInterval.Duration() <= 0 {
		return errors.New("cluster.heartbeat_interval must be > 0")
	}
	if c.Cluster.NodeTTL.Duration() <= 0 {
		return errors.New("cluster.node_ttl must be > 0")
	}
	for k, v := range c.Cluster.NodeLabels {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return errors.New("cluster.node_labels keys and values must not be empty")
		}
	}
	if c.Cluster.AuthTokenEnv != "" && !envVarNameRe.MatchString(c.Cluster.AuthTokenEnv) {
		return fmt.Errorf("cluster.auth_token_env %q must be an environment variable name", c.Cluster.AuthTokenEnv)
	}
	if err := c.Jobs.validate(); err != nil {
		return err
	}

	if len(c.Models) == 0 {
		return errors.New("models must contain at least one model")
	}

	seen := make(map[string]struct{}, len(c.Models))
	seenAliases := make(map[string]string, len(c.Models))
	for i := range c.Models {
		m := &c.Models[i]
		label := fmt.Sprintf("models[%d]", i)
		if strings.TrimSpace(m.Name) == "" {
			return fmt.Errorf("%s: name is required", label)
		}
		label = fmt.Sprintf("models[%q]", m.Name)
		if _, dup := seen[m.Name]; dup {
			return fmt.Errorf("%s: duplicate model name", label)
		}
		seen[m.Name] = struct{}{}

		if err := m.validate(label); err != nil {
			return err
		}
	}

	// Validate alias uniqueness across model names and all aliases.
	for i := range c.Models {
		m := &c.Models[i]
		label := fmt.Sprintf("models[%q]", m.Name)
		for _, alias := range m.Aliases {
			alias = strings.TrimSpace(alias)
			if _, clash := seen[alias]; clash {
				return fmt.Errorf("%s: alias %q collides with a model name", label, alias)
			}
			if owner, dup := seenAliases[alias]; dup {
				return fmt.Errorf("%s: alias %q already used by model %q", label, alias, owner)
			}
			seenAliases[alias] = m.Name
		}
	}

	// Validate modes: their name/alias must not collide with models/aliases and
	// every option must reference an existing, non-pinned model.
	identifierOwner := make(map[string]string)
	for name := range seen {
		identifierOwner[name] = "model"
	}
	for alias, modelName := range seenAliases {
		identifierOwner[alias] = "alias of " + modelName
	}
	modelModeOwner := make(map[string]string)
	for modeName, mc := range c.Modes {
		if strings.TrimSpace(modeName) == "" || strings.TrimSpace(modeName) != modeName {
			return fmt.Errorf("modes: invalid mode name %q", modeName)
		}
		if owner, clash := identifierOwner[modeName]; clash {
			return fmt.Errorf("modes[%q]: name collides with %s", modeName, owner)
		}
		alias := strings.TrimSpace(mc.Alias)
		if alias == "" {
			alias = modeName
		}
		if alias != modeName {
			if owner, clash := identifierOwner[alias]; clash {
				return fmt.Errorf("modes[%q]: alias %q collides with %s", modeName, alias, owner)
			}
		}
		if len(mc.Options) == 0 {
			return fmt.Errorf("modes[%q]: options must contain at least one option", modeName)
		}
		if strings.TrimSpace(mc.Default) == "" {
			return fmt.Errorf("modes[%q]: default option is required", modeName)
		}
		if _, ok := mc.Options[mc.Default]; !ok {
			return fmt.Errorf("modes[%q]: default option %q is not in options", modeName, mc.Default)
		}
		for opt, target := range mc.Options {
			if strings.TrimSpace(opt) == "" || strings.TrimSpace(opt) != opt {
				return fmt.Errorf("modes[%q]: invalid option name %q", modeName, opt)
			}
			if strings.EqualFold(opt, "off") {
				return fmt.Errorf("modes[%q]: option name %q is reserved for unloading the mode", modeName, opt)
			}
			target = strings.TrimSpace(target)
			if target == "" {
				return fmt.Errorf("modes[%q]: option %q has empty model", modeName, opt)
			}
			found := false
			for i := range c.Models {
				if c.Models[i].Name == target {
					if c.Models[i].Pinned {
						return fmt.Errorf("modes[%q]: option %q references pinned model %q; modes require non-pinned models", modeName, opt, target)
					}
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("modes[%q]: option %q references unknown model %q", modeName, opt, target)
			}
			if prevMode, owned := modelModeOwner[target]; owned && prevMode != modeName {
				return fmt.Errorf("modes[%q]: model %q is already owned by mode %q", modeName, target, prevMode)
			}
			modelModeOwner[target] = modeName
		}
		identifierOwner[modeName] = "mode " + modeName
		if alias != modeName {
			identifierOwner[alias] = "mode alias of " + modeName
		}
	}
	if err := c.validateRoutes(identifierOwner); err != nil {
		return err
	}
	return nil
}

func validateGPUSpec(spec string) error {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" || strings.EqualFold(trimmed, "auto") {
		return nil
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "name:") {
		if strings.TrimSpace(trimmed[len("name:"):]) == "" {
			return errors.New("gpu name selector must not be empty")
		}
		return nil
	}
	parts := strings.Split(trimmed, ",")
	allNumeric := true
	seen := map[string]bool{}
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			allNumeric = false
			break
		}
		for _, r := range p {
			if r < '0' || r > '9' {
				allNumeric = false
				break
			}
		}
		if !allNumeric {
			break
		}
		if seen[p] {
			return fmt.Errorf("duplicate GPU index %q", p)
		}
		seen[p] = true
	}
	if allNumeric {
		return nil
	}
	if strings.Contains(trimmed, ",") {
		return fmt.Errorf("invalid gpu selector %q", spec)
	}
	if strings.HasPrefix(trimmed, "-") || strings.ContainsAny(trimmed, " \t\n") {
		return fmt.Errorf("invalid gpu selector %q", spec)
	}
	return nil
}

func (m *ModelConfig) validate(label string) error {
	switch m.Engine {
	case EngineMock, EngineVLLMSleep, EngineProcess, EnginePinned, EngineK8sPod:
	default:
		return fmt.Errorf("%s: unknown engine %q (want mock, vllm_sleep, process, pinned, or k8s_pod)", label, m.Engine)
	}

	if m.VramMB < 0 {
		return fmt.Errorf("%s: vram_mb must be >= 0", label)
	}
	if m.HostRAMMB < 0 {
		return fmt.Errorf("%s: host_ram_mb must be >= 0", label)
	}
	if m.IdleTTL.Duration() <= 0 {
		return fmt.Errorf("%s: idle_ttl must be > 0", label)
	}
	if m.SleepL2TTL.IsSet() && m.SleepL2TTL.Duration() <= 0 {
		return fmt.Errorf("%s: sleep_l2_ttl must be > 0", label)
	}
	if m.StartupTimeout.Duration() <= 0 {
		return fmt.Errorf("%s: startup_timeout must be > 0", label)
	}
	if m.ShutdownTimeout.Duration() <= 0 {
		return fmt.Errorf("%s: shutdown_timeout must be > 0", label)
	}
	if !strings.HasPrefix(m.HealthPath, "/") {
		return fmt.Errorf("%s: health_path %q must start with /", label, m.HealthPath)
	}
	if err := validateGPUSpec(m.GPU); err != nil {
		return fmt.Errorf("%s: gpu: %w", label, err)
	}
	if m.APIKeyEnv != "" && !envVarNameRe.MatchString(m.APIKeyEnv) {
		return fmt.Errorf("%s: api_key_env %q must be an environment variable name (e.g. GAMING_API_KEY)", label, m.APIKeyEnv)
	}
	for i, a := range m.Aliases {
		if strings.TrimSpace(a) == "" {
			return fmt.Errorf("%s: aliases[%d] must not be empty", label, i)
		}
		if strings.TrimSpace(a) != a {
			return fmt.Errorf("%s: aliases[%d] must not have leading/trailing whitespace", label, i)
		}
	}
	if m.Mock.WakeDelay.Duration() < 0 {
		return fmt.Errorf("%s: mock.wake_delay must be >= 0", label)
	}
	if m.Mock.SleepDelay.Duration() < 0 {
		return fmt.Errorf("%s: mock.sleep_delay must be >= 0", label)
	}
	if m.Mock.StreamTokenDelay.Duration() < 0 {
		return fmt.Errorf("%s: mock.stream_token_delay must be >= 0", label)
	}
	for k, v := range m.NodeSelector {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
			return fmt.Errorf("%s: node_selector keys and values must not be empty", label)
		}
	}
	for k := range m.Env {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("%s: env keys must not be empty", label)
		}
	}

	for k := range m.DefaultParams {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("%s: default_params keys must not be empty", label)
		}
		if k == "model" {
			return fmt.Errorf("%s: default_params must not set \"model\"; use upstream_model instead", label)
		}
	}
	if m.Warmup != nil {
		if !strings.HasPrefix(m.Warmup.Path, "/") {
			return fmt.Errorf("%s: warmup.path %q must start with /", label, m.Warmup.Path)
		}
		switch strings.ToUpper(strings.TrimSpace(m.Warmup.Method)) {
		case "GET", "POST":
		default:
			return fmt.Errorf("%s: warmup.method %q must be GET or POST", label, m.Warmup.Method)
		}
		if m.Warmup.Timeout.Duration() <= 0 {
			return fmt.Errorf("%s: warmup.timeout must be > 0", label)
		}
	}

	if m.Engine != EngineK8sPod && m.K8sPod != nil {
		return fmt.Errorf("%s: k8s_pod settings are only valid with engine %q", label, EngineK8sPod)
	}
	if m.Engine != EngineVLLMSleep && m.ReloadOnUnknownSleep != nil {
		return fmt.Errorf("%s: reload_on_unknown_sleep is only valid with engine %q", label, EngineVLLMSleep)
	}

	switch m.Engine {
	case EngineMock:
		if m.Pinned {
			return fmt.Errorf("%s: pinned is only valid with engine %q", label, EnginePinned)
		}
		if m.Endpoint != "" {
			return fmt.Errorf("%s: engine %q does not support endpoint", label, EngineMock)
		}
		if len(m.Command) > 0 {
			return fmt.Errorf("%s: engine %q does not support command", label, EngineMock)
		}
		if len(m.Env) > 0 {
			return fmt.Errorf("%s: engine %q does not support env", label, EngineMock)
		}

	case EngineVLLMSleep:
		if m.Pinned {
			return fmt.Errorf("%s: pinned is only valid with engine %q", label, EnginePinned)
		}
		if err := validateHTTPURL(m.Endpoint, label+".endpoint"); err != nil {
			return err
		}
		if len(m.Command) > 0 {
			return fmt.Errorf("%s: engine %q does not support command", label, EngineVLLMSleep)
		}
		if len(m.Env) > 0 {
			return fmt.Errorf("%s: engine %q does not support env", label, EngineVLLMSleep)
		}
		if m.Mock != (MockConfig{}) {
			return fmt.Errorf("%s: mock settings are only valid with engine %q", label, EngineMock)
		}

	case EngineProcess:
		if m.Pinned {
			return fmt.Errorf("%s: pinned is only valid with engine %q", label, EnginePinned)
		}
		if len(m.Command) == 0 || strings.TrimSpace(m.Command[0]) == "" {
			return fmt.Errorf("%s: command is required for engine %q", label, EngineProcess)
		}
		if m.Endpoint != "" {
			return fmt.Errorf("%s: engine %q does not support endpoint", label, EngineProcess)
		}
		if m.Mock != (MockConfig{}) {
			return fmt.Errorf("%s: mock settings are only valid with engine %q", label, EngineMock)
		}

	case EnginePinned:
		if !m.Pinned {
			return fmt.Errorf("%s: engine %q requires pinned: true", label, EnginePinned)
		}
		if err := validateHTTPURL(m.Endpoint, label+".endpoint"); err != nil {
			return err
		}
		if len(m.Command) > 0 {
			return fmt.Errorf("%s: engine %q does not support command", label, EnginePinned)
		}
		if m.Mock != (MockConfig{}) {
			return fmt.Errorf("%s: mock settings are only valid with engine %q", label, EngineMock)
		}

	case EngineK8sPod:
		if m.Pinned {
			return fmt.Errorf("%s: pinned is only valid with engine %q", label, EnginePinned)
		}
		if m.Endpoint != "" {
			return fmt.Errorf("%s: engine %q does not support endpoint", label, EngineK8sPod)
		}
		if len(m.Command) > 0 {
			return fmt.Errorf("%s: engine %q uses k8s_pod.command, not top-level command", label, EngineK8sPod)
		}
		if len(m.Env) > 0 {
			return fmt.Errorf("%s: engine %q uses k8s_pod.env, not top-level env", label, EngineK8sPod)
		}
		if m.Mock != (MockConfig{}) {
			return fmt.Errorf("%s: mock settings are only valid with engine %q", label, EngineMock)
		}
		if m.K8sPod == nil {
			return fmt.Errorf("%s: k8s_pod block is required for engine %q", label, EngineK8sPod)
		}
		if strings.TrimSpace(m.K8sPod.Image) == "" {
			return fmt.Errorf("%s: k8s_pod.image is required", label)
		}
		switch m.K8sPod.ImagePullPolicy {
		case "", "Always", "IfNotPresent", "Never":
		default:
			return fmt.Errorf("%s: k8s_pod.image_pull_policy %q must be Always, IfNotPresent, or Never", label, m.K8sPod.ImagePullPolicy)
		}
		if m.K8sPod.ContainerPort < 1 || m.K8sPod.ContainerPort > 65535 {
			return fmt.Errorf("%s: k8s_pod.container_port must be between 1 and 65535", label)
		}
		for i, vm := range m.K8sPod.VolumeMounts {
			vlabel := fmt.Sprintf("%s: k8s_pod.volume_mounts[%d]", label, i)
			if strings.TrimSpace(vm.Name) == "" {
				return fmt.Errorf("%s: name is required", vlabel)
			}
			if !strings.HasPrefix(vm.MountPath, "/") {
				return fmt.Errorf("%s: mount_path must start with /", vlabel)
			}
			sources := 0
			if strings.TrimSpace(vm.PVCName) != "" {
				sources++
			}
			if strings.TrimSpace(vm.HostPath) != "" {
				sources++
			}
			if vm.EmptyDir {
				sources++
			}
			if sources != 1 {
				return fmt.Errorf("%s: exactly one of pvc_name, host_path, or empty_dir is required", vlabel)
			}
		}
		if m.K8sPod.Resources != nil {
			for k, v := range m.K8sPod.Resources.Requests {
				if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
					return fmt.Errorf("%s: k8s_pod.resources.requests keys and values must not be empty", label)
				}
			}
			for k, v := range m.K8sPod.Resources.Limits {
				if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
					return fmt.Errorf("%s: k8s_pod.resources.limits keys and values must not be empty", label)
				}
			}
		}
		seenClaimNames := make(map[string]struct{}, len(m.K8sPod.ResourceClaims))
		for i, rc := range m.K8sPod.ResourceClaims {
			rclabel := fmt.Sprintf("%s: k8s_pod.resource_claims[%d]", label, i)
			name := strings.TrimSpace(rc.Name)
			if name == "" {
				return fmt.Errorf("%s: name is required", rclabel)
			}
			if _, dup := seenClaimNames[name]; dup {
				return fmt.Errorf("%s: duplicate name %q", rclabel, name)
			}
			seenClaimNames[name] = struct{}{}
			hasRequest := strings.TrimSpace(rc.ResourceClaimName) != ""
			hasTemplate := strings.TrimSpace(rc.ResourceClaimTemplateName) != ""
			if hasRequest == hasTemplate {
				return fmt.Errorf("%s (claim %q): exactly one of resource_claim_name or resource_claim_template_name is required", rclabel, name)
			}
		}
	}
	return nil
}

func validateHTTPURL(raw, field string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%s is required", field)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: invalid URL %q: %w", field, raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%s: URL %q must use http or https", field, raw)
	}
	if u.Host == "" {
		return fmt.Errorf("%s: URL %q must include a host", field, raw)
	}
	return nil
}
