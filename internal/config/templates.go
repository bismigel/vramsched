package config

import "fmt"

// resolveTemplates merges every model's referenced template into the model.
// It runs after YAML decoding and before defaults/validation so that defaults
// and engine-specific validation apply to the merged result. Templates stay
// populated and each model keeps its template name for introspection.
func (c *Config) resolveTemplates() error {
	for name, tpl := range c.Templates {
		if tpl.Template != "" {
			return fmt.Errorf("templates[%q]: template field is not allowed in a template", name)
		}
	}
	for i := range c.Models {
		m := &c.Models[i]
		if m.Template == "" {
			continue
		}
		tpl, ok := c.Templates[m.Template]
		if !ok {
			return fmt.Errorf("model %q references unknown template %q", m.Name, m.Template)
		}
		*m = mergeModel(tpl, *m)
	}
	return nil
}

// mergeModel returns model with template values filled in wherever model's
// field is unset. Model keys win, slices replace wholesale when non-empty and
// mutable template values are deep-copied.
func mergeModel(tpl, model ModelConfig) ModelConfig {
	out := ModelConfig{
		Name:                 pickString(model.Name, tpl.Name),
		Engine:               EngineType(pickString(string(model.Engine), string(tpl.Engine))),
		Template:             model.Template,
		Pinned:               model.Pinned || tpl.Pinned,
		Endpoint:             pickString(model.Endpoint, tpl.Endpoint),
		Command:              pickSlice(model.Command, tpl.Command),
		Env:                  mergeStringMaps(tpl.Env, model.Env),
		VramMB:               pickInt64(model.VramMB, tpl.VramMB),
		HostRAMMB:            pickInt64(model.HostRAMMB, tpl.HostRAMMB),
		IdleTTL:              pickDuration(model.IdleTTL, tpl.IdleTTL),
		SleepL2TTL:           pickDuration(model.SleepL2TTL, tpl.SleepL2TTL),
		StartupTimeout:       pickDuration(model.StartupTimeout, tpl.StartupTimeout),
		ShutdownTimeout:      pickDuration(model.ShutdownTimeout, tpl.ShutdownTimeout),
		HealthPath:           pickString(model.HealthPath, tpl.HealthPath),
		NodeSelector:         mergeStringMaps(tpl.NodeSelector, model.NodeSelector),
		GPU:                  pickString(model.GPU, tpl.GPU),
		Aliases:              pickSlice(model.Aliases, tpl.Aliases),
		UpstreamModel:        pickString(model.UpstreamModel, tpl.UpstreamModel),
		APIKeyEnv:            pickString(model.APIKeyEnv, tpl.APIKeyEnv),
		DefaultParams:        mergeAnyMaps(tpl.DefaultParams, model.DefaultParams),
		Warmup:               pickWarmup(model.Warmup, tpl.Warmup),
		ReloadOnUnknownSleep: pickBoolPtr(model.ReloadOnUnknownSleep, tpl.ReloadOnUnknownSleep),
		Mock: MockConfig{
			WakeDelay:        pickDuration(model.Mock.WakeDelay, tpl.Mock.WakeDelay),
			SleepDelay:       pickDuration(model.Mock.SleepDelay, tpl.Mock.SleepDelay),
			StreamTokenDelay: pickDuration(model.Mock.StreamTokenDelay, tpl.Mock.StreamTokenDelay),
		},
		K8sPod: pickK8sPod(model.K8sPod, tpl.K8sPod),
	}
	return out
}

func pickString(model, tpl string) string {
	if model != "" {
		return model
	}
	return tpl
}

func pickInt64(model, tpl int64) int64 {
	if model != 0 {
		return model
	}
	return tpl
}

func pickDuration(model, tpl Duration) Duration {
	if model.IsSet() {
		return model
	}
	return tpl
}

func pickBoolPtr(model, tpl *bool) *bool {
	if model != nil {
		return copyBoolPtr(model)
	}
	return copyBoolPtr(tpl)
}

func pickSlice(model, tpl []string) []string {
	if len(model) > 0 {
		return copyStringSlice(model)
	}
	return copyStringSlice(tpl)
}

func pickWarmup(model, tpl *WarmupConfig) *WarmupConfig {
	if model != nil {
		c := *model
		return &c
	}
	if tpl != nil {
		c := *tpl
		return &c
	}
	return nil
}

func pickK8sPod(model, tpl *K8sPodConfig) *K8sPodConfig {
	if model == nil {
		return copyK8sPod(tpl)
	}
	if tpl == nil {
		return copyK8sPod(model)
	}
	return &K8sPodConfig{
		Namespace:         pickString(model.Namespace, tpl.Namespace),
		PodNamePrefix:     pickString(model.PodNamePrefix, tpl.PodNamePrefix),
		Image:             pickString(model.Image, tpl.Image),
		ImagePullPolicy:   pickString(model.ImagePullPolicy, tpl.ImagePullPolicy),
		Command:           pickSlice(model.Command, tpl.Command),
		Args:              pickSlice(model.Args, tpl.Args),
		Env:               mergeStringMaps(tpl.Env, model.Env),
		ContainerPort:     pickInt(model.ContainerPort, tpl.ContainerPort),
		RuntimeClass:      pickString(model.RuntimeClass, tpl.RuntimeClass),
		NodeName:          pickString(model.NodeName, tpl.NodeName),
		ServiceAccount:    pickString(model.ServiceAccount, tpl.ServiceAccount),
		Kubeconfig:        pickString(model.Kubeconfig, tpl.Kubeconfig),
		Labels:            mergeStringMaps(tpl.Labels, model.Labels),
		PriorityClassName: pickString(model.PriorityClassName, tpl.PriorityClassName),
		VolumeMounts:      pickVolumeMounts(model.VolumeMounts, tpl.VolumeMounts),
		Resources:         pickResources(model.Resources, tpl.Resources),
		ResourceClaims:    pickResourceClaims(model.ResourceClaims, tpl.ResourceClaims),
		AdoptRunning:      pickBoolPtr(model.AdoptRunning, tpl.AdoptRunning),
		GPUEnvVar:         pickString(model.GPUEnvVar, tpl.GPUEnvVar),
		GPUEnvValue:       pickString(model.GPUEnvValue, tpl.GPUEnvValue),
	}
}

func pickInt(model, tpl int) int {
	if model != 0 {
		return model
	}
	return tpl
}

func copyBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func copyStringSlice(s []string) []string {
	if s == nil {
		return nil
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}

func copyStringMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// mergeStringMaps returns the union of base and override (override wins),
// deep-copied. A nil result only when both inputs are nil.
func mergeStringMaps(base, override map[string]string) map[string]string {
	if base == nil && override == nil {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}

func mergeAnyMaps(base, override map[string]any) map[string]any {
	if base == nil && override == nil {
		return nil
	}
	out := make(map[string]any, len(base)+len(override))
	for k, v := range base {
		out[k] = deepCopyAny(v)
	}
	for k, v := range override {
		out[k] = deepCopyAny(v)
	}
	return out
}

// deepCopyAny recursively copies values decoded from YAML so that merged
// default_params entries never share mutable state.
func deepCopyAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		if x == nil {
			return nil
		}
		out := make(map[string]any, len(x))
		for k, vv := range x {
			out[k] = deepCopyAny(vv)
		}
		return out
	case map[any]any:
		if x == nil {
			return nil
		}
		out := make(map[any]any, len(x))
		for k, vv := range x {
			out[k] = deepCopyAny(vv)
		}
		return out
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, vv := range x {
			out[i] = deepCopyAny(vv)
		}
		return out
	default:
		return v
	}
}

func copyVolumeMounts(s []K8sVolumeMount) []K8sVolumeMount {
	if s == nil {
		return nil
	}
	out := make([]K8sVolumeMount, len(s))
	copy(out, s)
	return out
}

func pickVolumeMounts(model, tpl []K8sVolumeMount) []K8sVolumeMount {
	if len(model) > 0 {
		return copyVolumeMounts(model)
	}
	return copyVolumeMounts(tpl)
}

func copyResources(r *K8sPodResources) *K8sPodResources {
	if r == nil {
		return nil
	}
	return &K8sPodResources{
		Requests: copyStringMap(r.Requests),
		Limits:   copyStringMap(r.Limits),
	}
}

func pickResources(model, tpl *K8sPodResources) *K8sPodResources {
	if model != nil {
		return copyResources(model)
	}
	return copyResources(tpl)
}

func copyResourceClaims(s []K8sPodResourceClaim) []K8sPodResourceClaim {
	if s == nil {
		return nil
	}
	out := make([]K8sPodResourceClaim, len(s))
	copy(out, s)
	return out
}

func pickResourceClaims(model, tpl []K8sPodResourceClaim) []K8sPodResourceClaim {
	if len(model) > 0 {
		return copyResourceClaims(model)
	}
	return copyResourceClaims(tpl)
}

func copyK8sPod(k *K8sPodConfig) *K8sPodConfig {
	if k == nil {
		return nil
	}
	return &K8sPodConfig{
		Namespace:         k.Namespace,
		PodNamePrefix:     k.PodNamePrefix,
		Image:             k.Image,
		ImagePullPolicy:   k.ImagePullPolicy,
		Command:           copyStringSlice(k.Command),
		Args:              copyStringSlice(k.Args),
		Env:               copyStringMap(k.Env),
		ContainerPort:     k.ContainerPort,
		RuntimeClass:      k.RuntimeClass,
		NodeName:          k.NodeName,
		ServiceAccount:    k.ServiceAccount,
		Kubeconfig:        k.Kubeconfig,
		Labels:            copyStringMap(k.Labels),
		PriorityClassName: k.PriorityClassName,
		VolumeMounts:      copyVolumeMounts(k.VolumeMounts),
		Resources:         copyResources(k.Resources),
		ResourceClaims:    copyResourceClaims(k.ResourceClaims),
		AdoptRunning:      copyBoolPtr(k.AdoptRunning),
		GPUEnvVar:         k.GPUEnvVar,
		GPUEnvValue:       k.GPUEnvValue,
	}
}
