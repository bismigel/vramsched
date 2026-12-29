package config

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

const jobsBaseYAML = `server:
  listen_addr: ":8080"
models:
  - name: m
    engine: mock
`

// Deliberately not in validation order: parsing must not depend on YAML order.
const jobsPresetsYAML = `    presets:
      hd:
        workflow: hd
        vram_mb: 4096
      fast:
        workflow: fast
        vram_mb: 1024
      balanced:
        workflow: balanced
        vram_mb: 2048
`

func jobsDocument(stateDir, pool, image string) string {
	return jobsBaseYAML + fmt.Sprintf("jobs:\n  state_dir: %q\n  batch_pool: %q\n  image:\n%s", stateDir, pool, image)
}

func validJobsConfig() *JobsConfig {
	return &JobsConfig{
		StateDir:  "/var/lib/vramsched/jobs",
		BatchPool: "batch-a",
		Image: ImageJobConfig{
			MaxRuntime:  explicitDuration(5 * time.Minute),
			MaxResultMB: 16,
			Presets: map[string]ImagePresetConfig{
				"fast":     {Workflow: "fast", VRAMMB: 1024},
				"balanced": {Workflow: "balanced", VRAMMB: 2048},
				"hd":       {Workflow: "hd", VRAMMB: 4096},
			},
		},
	}
}

func explicitDuration(d time.Duration) Duration { return Duration{v: d, set: true} }

func TestJobsOptionalAndValidDefaults(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
	}{{"absent", jobsBaseYAML}, {"null", jobsBaseYAML + "jobs: null\n"}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tc.yaml))
			if err != nil || cfg.Jobs != nil {
				t.Fatalf("Parse: config=%+v err=%v, want nil Jobs", cfg, err)
			}
		})
	}
	cfg, err := Parse([]byte(jobsDocument("/var/lib/vramsched/jobs", "batch-a", jobsPresetsYAML)))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Jobs == nil || cfg.Jobs.Image.MaxRuntime.Duration() != 5*time.Minute || cfg.Jobs.Image.MaxResultMB != 16 {
		t.Fatalf("jobs defaults = %+v", cfg.Jobs)
	}
	for key, workflow := range map[string]string{"fast": "fast", "balanced": "balanced", "hd": "hd"} {
		if cfg.Jobs.Image.Presets[key].Workflow != workflow {
			t.Errorf("preset %s = %+v", key, cfg.Jobs.Image.Presets[key])
		}
	}
}

func TestJobsOmittedDefaultsEqualExplicit(t *testing.T) {
	omitted, err := Parse([]byte(jobsDocument("/jobs", "pool-a", jobsPresetsYAML)))
	if err != nil {
		t.Fatal(err)
	}
	images := map[string]string{
		"explicit":    "    max_runtime: 5m\n    max_result_mb: 16\n" + jobsPresetsYAML,
		"zero_result": "    max_result_mb: 0\n" + jobsPresetsYAML,
	}
	for name, image := range images {
		t.Run(name, func(t *testing.T) {
			cfg, err := Parse([]byte(jobsDocument("/jobs", "pool-a", image)))
			if err != nil {
				t.Fatal(err)
			}
			if !semEqual(omitted.Jobs, cfg.Jobs) {
				t.Fatalf("defaults differ: omitted=%+v explicit=%+v", omitted.Jobs, cfg.Jobs)
			}
		})
	}
}

func TestJobsEmptyAndNullValues(t *testing.T) {
	for _, tc := range []struct {
		name, yaml, want string
	}{
		{"empty block", jobsBaseYAML + "jobs: {}\n", "jobs.state_dir"},
		{"null image", jobsBaseYAML + "jobs:\n  state_dir: /jobs\n  batch_pool: pool-a\n  image: null\n", "jobs.image.presets.fast is required"},
		{"null presets", jobsDocument("/jobs", "pool-a", "    presets: null\n"), "jobs.image.presets.fast is required"},
		{"null preset", jobsDocument("/jobs", "pool-a", strings.Replace(jobsPresetsYAML, "      fast:\n        workflow: fast\n        vram_mb: 1024", "      fast: null", 1)), "jobs.image.presets.fast.workflow"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Fatalf("error = %v, want prefix %q", err, tc.want)
			}
		})
	}
}

func TestJobsValidation(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(*JobsConfig)
		want      string
		forbidden string
	}{
		{"empty", func(j *JobsConfig) { *j = JobsConfig{} }, "jobs.state_dir", ""},
		{"relative path", func(j *JobsConfig) { j.StateDir = "relative" }, "jobs.state_dir", "relative"},
		{"unclean path", func(j *JobsConfig) { j.StateDir = "/tmp/../jobs" }, "jobs.state_dir", "/tmp/../jobs"},
		{"trailing slash", func(j *JobsConfig) { j.StateDir = "/tmp/jobs/" }, "jobs.state_dir", ""},
		{"volume root", func(j *JobsConfig) { j.StateDir = "/" }, "jobs.state_dir", ""},
		{"pool whitespace", func(j *JobsConfig) { j.BatchPool = " batch " }, "jobs.batch_pool", " batch "},
		{"pool URL", func(j *JobsConfig) { j.BatchPool = "https://example.com" }, "jobs.batch_pool", "https://example.com"},
		{"pool shell", func(j *JobsConfig) { j.BatchPool = "batch;echo" }, "jobs.batch_pool", "batch;echo"},
		{"runtime zero", func(j *JobsConfig) { j.Image.MaxRuntime = explicitDuration(0) }, "jobs.image.max_runtime", ""},
		{"runtime below min", func(j *JobsConfig) { j.Image.MaxRuntime = explicitDuration(time.Second - time.Nanosecond) }, "jobs.image.max_runtime", ""},
		{"runtime above max", func(j *JobsConfig) { j.Image.MaxRuntime = explicitDuration(time.Hour + time.Second) }, "jobs.image.max_runtime", ""},
		{"result negative", func(j *JobsConfig) { j.Image.MaxResultMB = -1 }, "jobs.image.max_result_mb", ""},
		{"result above max", func(j *JobsConfig) { j.Image.MaxResultMB = 65 }, "jobs.image.max_result_mb", ""},
		{"missing fast", func(j *JobsConfig) { delete(j.Image.Presets, "fast") }, "jobs.image.presets.fast is required", ""},
		{"missing balanced", func(j *JobsConfig) { delete(j.Image.Presets, "balanced") }, "jobs.image.presets.balanced is required", ""},
		{"missing hd", func(j *JobsConfig) { delete(j.Image.Presets, "hd") }, "jobs.image.presets.hd is required", ""},
		{"unknown sorted", func(j *JobsConfig) {
			j.Image.Presets["zeta"] = ImagePresetConfig{}
			j.Image.Presets["alpha"] = ImagePresetConfig{}
		}, "jobs.image.presets.alpha is not an allowed preset", ""},
		{"workflow whitespace", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: " fast ", VRAMMB: 1} }, "jobs.image.presets.fast.workflow", " fast "},
		{"workflow URL", func(j *JobsConfig) {
			j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "https://example.com", VRAMMB: 1}
		}, "jobs.image.presets.fast.workflow", "https://example.com"},
		{"workflow shell", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "fast;echo", VRAMMB: 1} }, "jobs.image.presets.fast.workflow", "fast;echo"},
		{"vram zero", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "fast"} }, "jobs.image.presets.fast.vram_mb", ""},
		{"vram negative", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "fast", VRAMMB: -1} }, "jobs.image.presets.fast.vram_mb", ""},
		{"vram above max", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "fast", VRAMMB: 1048577} }, "jobs.image.presets.fast.vram_mb", ""},
		{"runtime min valid", func(j *JobsConfig) { j.Image.MaxRuntime = explicitDuration(time.Second) }, "", ""},
		{"runtime max valid", func(j *JobsConfig) { j.Image.MaxRuntime = explicitDuration(time.Hour) }, "", ""},
		{"result min valid", func(j *JobsConfig) { j.Image.MaxResultMB = 1 }, "", ""},
		{"result max valid", func(j *JobsConfig) { j.Image.MaxResultMB = 64 }, "", ""},
		{"vram min valid", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "fast", VRAMMB: 1} }, "", ""},
		{"vram max valid", func(j *JobsConfig) { j.Image.Presets["fast"] = ImagePresetConfig{Workflow: "fast", VRAMMB: 1048576} }, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			j := validJobsConfig()
			tc.mutate(j)
			j.applyDefaults()
			err := j.validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("validate: %v", err)
				}
				return
			}
			if err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Fatalf("error = %v, want prefix %q", err, tc.want)
			}
			if tc.forbidden != "" && strings.Contains(err.Error(), tc.forbidden) {
				t.Fatalf("error echoes supplied value %q: %v", tc.forbidden, err)
			}
		})
	}
}

func TestJobsUnknownNestedYAML(t *testing.T) {
	for _, key := range []string{"command", "api_key"} {
		t.Run(key, func(t *testing.T) {
			image := strings.Replace(jobsPresetsYAML, "workflow: fast", "workflow: fast\n        "+key+": forbidden", 1)
			_, err := Parse([]byte(jobsDocument("/jobs", "pool-a", image)))
			if err == nil || !strings.Contains(err.Error(), "field "+key+" not found") {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestJobsDiffRequiresRestart(t *testing.T) {
	absent, err := Parse([]byte(jobsBaseYAML))
	if err != nil {
		t.Fatal(err)
	}
	present, err := Parse([]byte(jobsDocument("/jobs", "pool-a", jobsPresetsYAML)))
	if err != nil {
		t.Fatal(err)
	}
	plan, conflicts := Diff(absent, present, nil, nil, nil)
	want := Conflict{Subject: "jobs", Reason: "requires restart"}
	if plan != nil || len(conflicts) != 1 || conflicts[0] != want {
		t.Fatalf("Diff plan=%+v conflicts=%+v, want %+v", plan, conflicts, want)
	}
}
