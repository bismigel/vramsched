package config

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
)

// Conflict describes one reason a reload cannot be applied atomically.
// Subject is a model id, a mode name, or an immutable section name.
type Conflict struct {
	Subject string `json:"subject"`
	Field   string `json:"field,omitempty"`
	Reason  string `json:"reason"`
	State   string `json:"state,omitempty"`
}

// ModelChange describes one model-level change in a reload plan.
type ModelChange struct {
	ID   string       `json:"id"`
	Kind string       `json:"kind"` // add | remove | soft | hard
	Old  *ModelConfig `json:"old,omitempty"`
	New  *ModelConfig `json:"new,omitempty"`
}

// ModeChange describes one mode-level change in a reload plan.
type ModeChange struct {
	Name string      `json:"name"`
	Kind string      `json:"kind"` // add | remove | update
	Old  *ModeConfig `json:"old,omitempty"`
	New  *ModeConfig `json:"new,omitempty"`
}

// Plan is the atomic set of changes produced by Diff when there are no conflicts.
type Plan struct {
	Added     []ModelChange `json:"added,omitempty"`
	Removed   []ModelChange `json:"removed,omitempty"`
	Updated   []ModelChange `json:"updated,omitempty"`
	Modes     []ModeChange  `json:"modes,omitempty"`
	Unchanged int           `json:"unchanged"`
}

// Diff semantically compares two parsed configurations and returns either an
// atomic apply plan or every conflict found. It never touches runtime state;
// live, activeOption, and switching are callbacks injected by the caller.
func Diff(old, new *Config, live func(modelID string) (state string, inFlight int64, queued int, ok bool),
	activeOption func(mode string) string, switching func(mode string) bool) (*Plan, []Conflict) {

	var conflicts []Conflict

	// Rule 1: immutable sections.
	if !semEqual(old.Server, new.Server) {
		conflicts = append(conflicts, Conflict{Subject: "server", Reason: "requires restart"})
	}
	if !semEqual(old.Observability, new.Observability) {
		conflicts = append(conflicts, Conflict{Subject: "observability", Reason: "requires restart"})
	}
	if !semEqual(old.Telemetry, new.Telemetry) {
		conflicts = append(conflicts, Conflict{Subject: "telemetry", Reason: "requires restart"})
	}
	if !semEqual(old.Scheduler, new.Scheduler) {
		conflicts = append(conflicts, Conflict{Subject: "scheduler", Reason: "requires restart"})
	}
	if !semEqual(old.Cluster, new.Cluster) {
		conflicts = append(conflicts, Conflict{Subject: "cluster", Reason: "requires restart"})
	}
	if !semEqual(old.Jobs, new.Jobs) {
		conflicts = append(conflicts, Conflict{Subject: "jobs", Reason: "requires restart"})
	}

	if live == nil {
		live = func(string) (string, int64, int, bool) { return "", 0, 0, false }
	}
	if activeOption == nil {
		activeOption = func(string) string { return "" }
	}
	if switching == nil {
		switching = func(string) bool { return false }
	}

	oldModels := make(map[string]*ModelConfig, len(old.Models))
	for i := range old.Models {
		oldModels[old.Models[i].Name] = &old.Models[i]
	}
	newModels := make(map[string]*ModelConfig, len(new.Models))
	for i := range new.Models {
		newModels[new.Models[i].Name] = &new.Models[i]
	}

	// Models referenced by any option of the NEW modes map cannot be removed.
	referencedBy := make(map[string]string)
	routeReferencedBy := make(map[string]string)
	modeNames := make([]string, 0, len(new.Modes))
	for name := range new.Modes {
		modeNames = append(modeNames, name)
	}
	sort.Strings(modeNames)
	for _, modeName := range modeNames {
		mc := new.Modes[modeName]
		optNames := make([]string, 0, len(mc.Options))
		for opt := range mc.Options {
			optNames = append(optNames, opt)
		}
		sort.Strings(optNames)
		for _, opt := range optNames {
			modelID := mc.Options[opt]
			if _, exists := referencedBy[modelID]; !exists {
				referencedBy[modelID] = modeName
			}
		}
	}
	// Resolve each NEW route identifier against both configs so the route
	// still protects a model whose definition is being removed. Sort names so
	// conflict reporting is deterministic.
	routeNames := make([]string, 0, len(new.Routes))
	for name := range new.Routes {
		routeNames = append(routeNames, name)
	}
	sort.Strings(routeNames)
	for _, routeName := range routeNames {
		route := new.Routes[routeName]
		identifiers := make([]string, 0, len(route.Candidates)+1)
		if strings.TrimSpace(route.Target) != "" {
			identifiers = append(identifiers, strings.TrimSpace(route.Target))
		}
		for _, candidate := range route.Candidates {
			identifiers = append(identifiers, strings.TrimSpace(candidate))
		}
		for _, identifier := range identifiers {
			for _, modelID := range append(old.routeReferenceModels(identifier), new.routeReferenceModels(identifier)...) {
				if _, exists := routeReferencedBy[modelID]; !exists {
					routeReferencedBy[modelID] = routeName
				}
			}
		}
	}

	plan := &Plan{}

	// Additions and updates, in new-config model order.
	for i := range new.Models {
		nm := &new.Models[i]
		om, exists := oldModels[nm.Name]
		if !exists {
			plan.Added = append(plan.Added, ModelChange{ID: nm.Name, Kind: "add", New: nm})
			continue
		}

		hardFields := changedHardFields(om, nm)
		if len(hardFields) > 0 {
			state, inFlight, queued, ok := live(nm.Name)
			stateLabel := state
			if !ok {
				stateLabel = "unknown"
			}
			allowed := ok && state == "Unloaded" && inFlight == 0 && queued == 0
			if !allowed {
				for _, field := range hardFields {
					conflicts = append(conflicts, Conflict{
						Subject: nm.Name,
						Field:   field,
						Reason:  "hard change requires Unloaded",
						State:   stateLabel,
					})
				}
				continue
			}
			plan.Updated = append(plan.Updated, ModelChange{ID: nm.Name, Kind: "hard", Old: om, New: nm})
			continue
		}
		if softChanged(om, nm) {
			plan.Updated = append(plan.Updated, ModelChange{ID: nm.Name, Kind: "soft", Old: om, New: nm})
			continue
		}
		plan.Unchanged++
	}

	// Removals, in old-config model order.
	for i := range old.Models {
		om := &old.Models[i]
		if _, exists := newModels[om.Name]; exists {
			continue
		}
		state, inFlight, queued, ok := live(om.Name)
		stateLabel := state
		if !ok {
			stateLabel = "unknown"
		}
		busy := !(ok && state == "Unloaded" && inFlight == 0 && queued == 0)
		if busy {
			conflicts = append(conflicts, Conflict{
				Subject: om.Name,
				Field:   "state",
				Reason:  "removal requires Unloaded",
				State:   stateLabel,
			})
		}
		if modeName, referenced := referencedBy[om.Name]; referenced {
			conflicts = append(conflicts, Conflict{
				Subject: om.Name,
				Field:   "modes",
				Reason:  fmt.Sprintf("model is referenced by mode %q", modeName),
			})
		}
		if routeName, referenced := routeReferencedBy[om.Name]; referenced {
			conflicts = append(conflicts, Conflict{
				Subject: om.Name,
				Field:   "routes",
				Reason:  fmt.Sprintf("model is referenced by route %q", routeName),
			})
		}
		if !busy && referencedBy[om.Name] == "" && routeReferencedBy[om.Name] == "" {
			plan.Removed = append(plan.Removed, ModelChange{ID: om.Name, Kind: "remove", Old: om})
		}
	}

	// Rule 6: modes. Any mode mid-switch blocks reload, whether or not the
	// mode itself is present in the new config.
	allModeNames := make(map[string]struct{}, len(old.Modes)+len(new.Modes))
	for name := range old.Modes {
		allModeNames[name] = struct{}{}
	}
	for name := range new.Modes {
		allModeNames[name] = struct{}{}
	}
	sortedAllModes := make([]string, 0, len(allModeNames))
	for name := range allModeNames {
		sortedAllModes = append(sortedAllModes, name)
	}
	sort.Strings(sortedAllModes)
	for _, name := range sortedAllModes {
		if switching(name) {
			conflicts = append(conflicts, Conflict{
				Subject: name,
				Field:   "switching",
				Reason:  "mode switch in flight; retry after it completes",
			})
		}
	}

	// Mode changes and active-option survival, deterministic alphabetical order.
	sortedNewModes := make([]string, 0, len(new.Modes))
	for name := range new.Modes {
		sortedNewModes = append(sortedNewModes, name)
	}
	sort.Strings(sortedNewModes)
	for _, name := range sortedNewModes {
		nm := new.Modes[name]
		om, existed := old.Modes[name]
		if !existed {
			plan.Modes = append(plan.Modes, ModeChange{Name: name, Kind: "add", New: &nm})
			continue
		}

		active := activeOption(name)
		if active != "" && active != "off" {
			if _, survives := nm.Options[active]; !survives {
				conflicts = append(conflicts, Conflict{
					Subject: name,
					Field:   "active_option",
					Reason:  "active option removed; switch to off first",
				})
			}
		}
		if !semEqual(om, nm) {
			oldCopy := om
			plan.Modes = append(plan.Modes, ModeChange{Name: name, Kind: "update", Old: &oldCopy, New: &nm})
		}
	}

	sortedOldModes := make([]string, 0, len(old.Modes))
	for name := range old.Modes {
		if _, exists := new.Modes[name]; !exists {
			sortedOldModes = append(sortedOldModes, name)
		}
	}
	sort.Strings(sortedOldModes)
	for _, name := range sortedOldModes {
		om := old.Modes[name]
		active := activeOption(name)
		if active != "" && active != "off" {
			conflicts = append(conflicts, Conflict{
				Subject: name,
				Field:   "active_option",
				Reason:  "active option removed; switch to off first",
			})
		}
		plan.Modes = append(plan.Modes, ModeChange{Name: name, Kind: "remove", Old: &om})
	}

	if len(conflicts) > 0 {
		sort.SliceStable(conflicts, func(i, j int) bool {
			if conflicts[i].Subject != conflicts[j].Subject {
				return conflicts[i].Subject < conflicts[j].Subject
			}
			if conflicts[i].Field != conflicts[j].Field {
				return conflicts[i].Field < conflicts[j].Field
			}
			if conflicts[i].Reason != conflicts[j].Reason {
				return conflicts[i].Reason < conflicts[j].Reason
			}
			return conflicts[i].State < conflicts[j].State
		})
		return nil, conflicts
	}
	return plan, nil
}

func changedHardFields(old, new *ModelConfig) []string {
	var changed []string
	if old.Engine != new.Engine {
		changed = append(changed, "engine")
	}
	if old.Endpoint != new.Endpoint {
		changed = append(changed, "endpoint")
	}
	if !semEqual(old.Command, new.Command) {
		changed = append(changed, "command")
	}
	if !semEqual(old.Env, new.Env) {
		changed = append(changed, "env")
	}
	if old.GPU != new.GPU {
		changed = append(changed, "gpu")
	}
	if old.VramMB != new.VramMB {
		changed = append(changed, "vram_mb")
	}
	if old.HostRAMMB != new.HostRAMMB {
		changed = append(changed, "host_ram_mb")
	}
	if old.Pinned != new.Pinned {
		changed = append(changed, "pinned")
	}
	if !semEqual(old.NodeSelector, new.NodeSelector) {
		changed = append(changed, "node_selector")
	}
	if old.HealthPath != new.HealthPath {
		changed = append(changed, "health_path")
	}
	if !semEqual(old.StartupTimeout, new.StartupTimeout) {
		changed = append(changed, "startup_timeout")
	}
	if !semEqual(old.ShutdownTimeout, new.ShutdownTimeout) {
		changed = append(changed, "shutdown_timeout")
	}
	if !semEqual(old.Mock, new.Mock) {
		changed = append(changed, "mock")
	}
	if !semEqual(old.K8sPod, new.K8sPod) {
		changed = append(changed, "k8s_pod")
	}
	if !semEqual(old.ReloadOnUnknownSleep, new.ReloadOnUnknownSleep) {
		changed = append(changed, "reload_on_unknown_sleep")
	}
	return changed
}

func softChanged(old, new *ModelConfig) bool {
	return !semEqual(old.Aliases, new.Aliases) ||
		old.UpstreamModel != new.UpstreamModel ||
		!semEqual(old.DefaultParams, new.DefaultParams) ||
		!semEqual(old.IdleTTL, new.IdleTTL) ||
		!semEqual(old.SleepL2TTL, new.SleepL2TTL) ||
		!semEqual(old.Warmup, new.Warmup) ||
		old.APIKeyEnv != new.APIKeyEnv
}

var durationType = reflect.TypeOf(Duration{})

// semEqual compares two values deeply, except Duration values compare by their
// underlying time.Duration rather than by whether the field was explicitly set
// in YAML.
func semEqual(a, b any) bool {
	return semEqualValue(reflect.ValueOf(a), reflect.ValueOf(b))
}

func semEqualValue(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	if a.Type() == durationType {
		return a.Interface().(Duration).Duration() == b.Interface().(Duration).Duration()
	}
	switch a.Kind() {
	case reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return semEqualValue(a.Elem(), b.Elem())
	case reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return semEqualValue(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := 0; i < a.NumField(); i++ {
			if !semEqualValue(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := 0; i < a.Len(); i++ {
			if !semEqualValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Array:
		if a.Len() != b.Len() {
			return false
		}
		for i := 0; i < a.Len(); i++ {
			if !semEqualValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		iter := a.MapRange()
		for iter.Next() {
			bv := b.MapIndex(iter.Key())
			if !bv.IsValid() || !semEqualValue(iter.Value(), bv) {
				return false
			}
		}
		return true
	case reflect.Bool:
		return a.Bool() == b.Bool()
	case reflect.String:
		return a.String() == b.String()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return a.Int() == b.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return a.Uint() == b.Uint()
	case reflect.Float32, reflect.Float64:
		return a.Float() == b.Float()
	case reflect.Complex64, reflect.Complex128:
		return a.Complex() == b.Complex()
	default:
		if a.CanInterface() && b.CanInterface() {
			return reflect.DeepEqual(a.Interface(), b.Interface())
		}
		return false
	}
}
