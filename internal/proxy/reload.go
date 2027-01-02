package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"

	"github.com/bismigel/vramsched/internal/config"
)

// configMaps holds every config-derived model lookup map. The whole struct is
// immutable once published and swapped atomically on reload via
// Proxy.cfgMaps; readers load it once per request.
type configMaps struct {
	modelSelector map[string]map[string]string
	modelVRAM     map[string]int64
	modelAliases  map[string]string
	modelUpstream map[string]string
	modelGPU      map[string]string
	modelPinned   map[string]bool
	modelAPIKey   map[string]string
	modelDefaults map[string]map[string]any
	routes        map[string]RouteConfig
}

// ReloadResult is the summary returned by POST /api/v1/admin/reload.
type ReloadResult struct {
	Reloaded  bool     `json:"reloaded"`
	Added     []string `json:"added"`
	Removed   []string `json:"removed"`
	Updated   []string `json:"updated"`
	Unchanged int      `json:"unchanged"`
}

// Reloader is the narrow reload dependency used by the admin reload endpoint.
type Reloader interface {
	Reload(ctx context.Context) (*ReloadResult, error)
}

// ReloaderFunc adapts a function to Reloader.
type ReloaderFunc func(ctx context.Context) (*ReloadResult, error)

func (f ReloaderFunc) Reload(ctx context.Context) (*ReloadResult, error) { return f(ctx) }

// ReloadError is a classified reload rejection returned by a Reloader. The
// proxy maps it directly to an OpenAI-shaped 409 response.
type ReloadError struct {
	Status  int
	Code    string
	Message string
	Details map[string]any
}

func (e *ReloadError) Error() string { return e.Message }

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneSelectorMap(in map[string]map[string]string) map[string]map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]map[string]string, len(in))
	for k, v := range in {
		out[k] = cloneStringMap(v)
	}
	return out
}

func cloneAnyValueMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneDefaultParams(in map[string]map[string]any) map[string]map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneAnyValueMap(v)
	}
	return out
}

func configMapsFromOptions(opts Options) *configMaps {
	cm := &configMaps{
		modelSelector: cloneSelectorMap(opts.ModelSelector),
		modelVRAM:     make(map[string]int64, len(opts.ModelVRAM)),
		modelAliases:  cloneStringMap(opts.ModelAliases),
		modelUpstream: cloneStringMap(opts.ModelUpstream),
		modelGPU:      cloneStringMap(opts.ModelGPU),
		modelPinned:   make(map[string]bool, len(opts.ModelPinned)),
		modelAPIKey:   cloneStringMap(opts.ModelAPIKey),
		modelDefaults: cloneDefaultParams(opts.ModelDefaultParams),
		routes:        cloneRoutes(opts.Routes),
	}
	for k, v := range opts.ModelVRAM {
		cm.modelVRAM[k] = v
	}
	for k, v := range opts.ModelPinned {
		cm.modelPinned[k] = v
	}
	return cm
}

func configMapsFromConfig(cfg *config.Config) *configMaps {
	cm := &configMaps{
		modelSelector: make(map[string]map[string]string),
		modelVRAM:     make(map[string]int64),
		modelAliases:  make(map[string]string),
		modelUpstream: make(map[string]string),
		modelGPU:      make(map[string]string),
		modelPinned:   make(map[string]bool),
		modelAPIKey:   make(map[string]string),
		modelDefaults: make(map[string]map[string]any),
	}
	if cfg == nil {
		return cm
	}
	cm.routes = cloneRoutes(cfg.Routes)
	for _, mc := range cfg.Models {
		cm.modelSelector[mc.Name] = cloneStringMap(mc.NodeSelector)
		cm.modelVRAM[mc.Name] = mc.VramMB
		cm.modelGPU[mc.Name] = mc.GPU
		cm.modelPinned[mc.Name] = mc.Pinned
		if strings.TrimSpace(mc.APIKeyEnv) != "" {
			if key := strings.TrimSpace(os.Getenv(strings.TrimSpace(mc.APIKeyEnv))); key != "" {
				cm.modelAPIKey[mc.Name] = key
			}
		}
		if len(mc.DefaultParams) > 0 {
			cm.modelDefaults[mc.Name] = cloneAnyValueMap(mc.DefaultParams)
		}
		for _, alias := range mc.Aliases {
			alias = strings.TrimSpace(alias)
			if alias != "" {
				cm.modelAliases[alias] = mc.Name
			}
		}
		if mc.UpstreamModel != "" {
			cm.modelUpstream[mc.Name] = mc.UpstreamModel
		}
	}
	return cm
}

func (p *Proxy) loadConfigMaps() *configMaps {
	if cm := p.cfgMaps.Load(); cm != nil {
		return cm
	}
	return emptyConfigMaps
}

var emptyConfigMaps = &configMaps{}

// SetReloader registers the reload implementation used by the admin endpoint.
func (p *Proxy) SetReloader(r Reloader) {
	p.reloaderMu.Lock()
	p.reloader = r
	p.reloaderMu.Unlock()
}

func (p *Proxy) getReloader() Reloader {
	p.reloaderMu.RLock()
	r := p.reloader
	p.reloaderMu.RUnlock()
	return r
}

// ApplyConfig is the post-manager reload hook: it reconciles modes and swaps
// the config-derived lookup maps atomically. It never mutates maps in place.
func (p *Proxy) ApplyConfig(newCfg *config.Config, plan *config.Plan) error {
	cm := configMapsFromConfig(newCfg)
	if err := p.reconcileModes(newCfg, plan); err != nil {
		return err
	}
	p.cfgMaps.Store(cm)
	return nil
}

// ActiveOption implements app.ModeState.
func (p *Proxy) ActiveOption(mode string) string {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	if me := p.modes[mode]; me != nil {
		return me.activeOption
	}
	return ""
}

// Switching implements app.ModeState.
func (p *Proxy) Switching(mode string) bool {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	if me := p.modes[mode]; me != nil {
		return me.switching
	}
	return false
}

// reconcileModes applies the new modes map under modeMu. Active choices that
// still exist are preserved ("off" always survives), new modes start at their
// default without auto-waking, and removed modes are dropped. The full new
// state map is then persisted to modeStateFile.
func (p *Proxy) reconcileModes(newCfg *config.Config, plan *config.Plan) error {
	_ = plan // plan is validated by config.Diff; reconcile works from newCfg.

	p.modeMu.Lock()
	// Defensive re-check for the tiny race window between Diff and apply:
	// a mode switch may have started after Diff observed switching=false.
	// Skip every mutation and let the hook error turn the reload into 409.
	for name, me := range p.modes {
		if me.switching {
			p.modeMu.Unlock()
			return fmt.Errorf("mode %q has a switch in flight; retry after it completes", name)
		}
	}

	newModes := map[string]*modeEntry{}
	if newCfg != nil {
		names := make([]string, 0, len(newCfg.Modes))
		for name := range newCfg.Modes {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			mc := newCfg.Modes[name]
			options := make(map[string]string, len(mc.Options))
			for opt, target := range mc.Options {
				options[opt] = target
			}
			alias := strings.TrimSpace(mc.Alias)
			if alias == "" {
				alias = name
			}
			old := p.modes[name]
			active := ""
			if old != nil {
				active = old.activeOption
				if active != "" && active != modeOptionOff {
					if _, ok := options[active]; !ok {
						p.modeMu.Unlock()
						return fmt.Errorf("mode %q active option %q was removed; switch to off first", name, active)
					}
				}
			} else {
				active = mc.Default
				if active == "" || (active != modeOptionOff && options[active] == "") {
					if optNames := sortedOptionNames(options); len(optNames) > 0 {
						active = optNames[0]
					} else {
						active = modeOptionOff
					}
				}
			}
			newModes[name] = &modeEntry{
				name:          name,
				alias:         alias,
				defaultOption: mc.Default,
				options:       options,
				keepWarm:      mc.KeepWarmEnabled(),
				autoWake:      mc.AutoWakeEnabled(),
				activeOption:  active,
				switching:     false,
				switchingTo:   "",
			}
		}
	}

	// Removing a mode whose active option is not off would drop a live
	// selection; reject defensively if it flipped after Diff.
	for name, me := range p.modes {
		if _, exists := newModes[name]; exists {
			continue
		}
		if me.activeOption != "" && me.activeOption != modeOptionOff {
			p.modeMu.Unlock()
			return fmt.Errorf("mode %q active option %q was removed; switch to off first", name, me.activeOption)
		}
	}

	// Rebuild identifier and model-to-mode maps from scratch so stale aliases
	// and removed modes disappear.
	newIdentifiers := make(map[string]string, len(newModes)*2)
	newModelToMode := make(map[string]string)
	modeNames := make([]string, 0, len(newModes))
	for name := range newModes {
		modeNames = append(modeNames, name)
	}
	sort.Strings(modeNames)
	for _, name := range modeNames {
		me := newModes[name]
		newIdentifiers[me.name] = me.name
		newIdentifiers[me.alias] = me.name
		for _, modelID := range me.options {
			newModelToMode[modelID] = me.name
		}
	}

	p.modes = newModes
	p.modeIdentifiers = newIdentifiers
	p.modelToMode = newModelToMode
	p.modeMu.Unlock()

	p.saveModeStateFile()
	return nil
}

func (p *Proxy) registerReloadRoutes(mux *http.ServeMux) {
	admin := p.requireAdminAuth
	mux.Handle("POST /api/v1/admin/reload", admin(http.HandlerFunc(p.handleAdminReload)))
}

func (p *Proxy) handleAdminReload(w http.ResponseWriter, r *http.Request) {
	rl := p.getReloader()
	if rl == nil {
		writeAPIErrorDetails(w, http.StatusConflict, "config reload rejected", "invalid_request_error", "reload_unavailable", "", nil)
		return
	}
	res, err := rl.Reload(r.Context())
	if err != nil {
		var re *ReloadError
		if errors.As(err, &re) && re != nil {
			status := re.Status
			if status == 0 {
				status = http.StatusConflict
			}
			msg := re.Message
			if msg == "" {
				msg = "config reload rejected"
			}
			writeAPIErrorDetails(w, status, msg, "invalid_request_error", re.Code, "", re.Details)
			return
		}
		writeAPIErrorDetails(w, http.StatusConflict, "config reload rejected", "invalid_request_error", "reload_conflict", "", nil)
		return
	}
	if res == nil {
		res = &ReloadResult{Reloaded: true}
	}
	if res.Added == nil {
		res.Added = []string{}
	}
	if res.Removed == nil {
		res.Removed = []string{}
	}
	if res.Updated == nil {
		res.Updated = []string{}
	}
	writeJSON(w, http.StatusOK, res)
}
