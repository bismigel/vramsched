package config

import (
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"time"
)

// JobsConfig describes the optional jobs YAML section without starting a runtime.
type JobsConfig struct {
	StateDir  string         `yaml:"state_dir"`
	BatchPool string         `yaml:"batch_pool"`
	Image     ImageJobConfig `yaml:"image"`
}

// ImageJobConfig describes image workflow limits and presets.
type ImageJobConfig struct {
	MaxRuntime  Duration                     `yaml:"max_runtime"`
	MaxResultMB int64                        `yaml:"max_result_mb"`
	Presets     map[string]ImagePresetConfig `yaml:"presets"`
}

// ImagePresetConfig describes one named image workflow preset.
type ImagePresetConfig struct {
	Workflow string `yaml:"workflow"`
	VRAMMB   int64  `yaml:"vram_mb"`
}

var jobSlugRE = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

var imagePresetOrder = [...]string{"fast", "balanced", "hd"}

func (j *JobsConfig) applyDefaults() {
	if j == nil {
		return
	}
	if !j.Image.MaxRuntime.IsSet() {
		j.Image.MaxRuntime = NewDuration(5 * time.Minute)
	}
	if j.Image.MaxResultMB == 0 {
		j.Image.MaxResultMB = 16
	}
}

func (j *JobsConfig) validate() error {
	if j == nil {
		return nil
	}
	if j.StateDir == "" || !filepath.IsAbs(j.StateDir) || filepath.Clean(j.StateDir) != j.StateDir || filepath.Dir(j.StateDir) == j.StateDir {
		return fmt.Errorf("jobs.state_dir must be a clean absolute path other than a volume root")
	}
	if !jobSlugRE.MatchString(j.BatchPool) {
		return fmt.Errorf("jobs.batch_pool must be an ASCII slug")
	}
	if d := j.Image.MaxRuntime.Duration(); d < time.Second || d > time.Hour {
		return fmt.Errorf("jobs.image.max_runtime must be between 1s and 1h")
	}
	if j.Image.MaxResultMB < 1 || j.Image.MaxResultMB > 64 {
		return fmt.Errorf("jobs.image.max_result_mb must be between 1 and 64")
	}
	for _, key := range imagePresetOrder {
		if _, ok := j.Image.Presets[key]; !ok {
			return fmt.Errorf("jobs.image.presets.%s is required", key)
		}
	}
	var unknown []string
	for key := range j.Image.Presets {
		known := false
		for _, required := range imagePresetOrder {
			if key == required {
				known = true
				break
			}
		}
		if !known {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return fmt.Errorf("jobs.image.presets.%s is not an allowed preset", unknown[0])
	}
	for _, key := range imagePresetOrder {
		preset := j.Image.Presets[key]
		if !jobSlugRE.MatchString(preset.Workflow) {
			return fmt.Errorf("jobs.image.presets.%s.workflow must be an ASCII slug", key)
		}
		if preset.VRAMMB < 1 || preset.VRAMMB > 1048576 {
			return fmt.Errorf("jobs.image.presets.%s.vram_mb must be between 1 and 1048576", key)
		}
	}
	return nil
}
