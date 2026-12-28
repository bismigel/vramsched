package config

// demoConfigYAML is the in-memory configuration used by `vramsched serve --demo`.
// It is parsed through Parse so defaults and validation apply exactly as they do
// for a user-supplied config file.
const demoConfigYAML = `
server:
  listen_addr: ":8080"

telemetry:
  gpu: none
  require_telemetry: false

scheduler:
  sweep_interval: 5s
  safety_margin_mb: 0
  max_queue_depth: 8
  min_active_duration: 0s
  cancel_orphan_wakes: true

models:
  - name: demo-small
    engine: mock
    vram_mb: 2048
    host_ram_mb: 2048
    idle_ttl: 30s
    startup_timeout: 30s
    gpu: "auto"
    aliases: ["small"]
    mock:
      wake_delay: 750ms
      sleep_delay: 150ms
      stream_token_delay: 10ms

  - name: demo-large
    engine: mock
    vram_mb: 6144
    host_ram_mb: 6144
    idle_ttl: 30s
    startup_timeout: 30s
    gpu: "auto"
    aliases: ["large"]
    mock:
      wake_delay: 2500ms
      sleep_delay: 200ms
      stream_token_delay: 20ms

modes:
  demo:
    alias: local-demo
    default: small
    keep_warm: true
    options:
      small: demo-small
      large: demo-large
`

// DemoConfig returns the validated, in-memory configuration for `serve --demo`.
// It needs no hardware and no YAML file.
func DemoConfig() *Config {
	cfg, err := Parse([]byte(demoConfigYAML))
	if err != nil {
		panic("config: invalid built-in demo configuration: " + err.Error())
	}
	cfg.Demo = true
	return cfg
}
