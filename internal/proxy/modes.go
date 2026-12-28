package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
)

const modeOptionOff = "off"

// ModeDef describes a switchable group of mutually exclusive models.
type ModeDef struct {
	Name     string
	Alias    string
	Default  string
	Options  map[string]string // option name -> model id
	KeepWarm bool
	AutoWake bool
}

type modeEntry struct {
	name           string
	alias          string
	defaultOption  string
	options        map[string]string
	keepWarm       bool
	autoWake       bool
	activeOption   string // option name or "off"
	switching      bool
	switchingTo    string
	switchingSince time.Time
}

type modeSnapshot struct {
	name           string
	alias          string
	defaultOption  string
	activeOption   string
	activeModel    string
	options        map[string]string
	keepWarm       bool
	autoWake       bool
	switching      bool
	switchingTo    string
	switchingSince time.Time
}

type modeModelState struct {
	ID       string `json:"id"`
	State    string `json:"state"`
	InFlight int64  `json:"in_flight"`
	Pinned   bool   `json:"pinned"`
	GPU      string `json:"gpu,omitempty"`
}

type modeStatus struct {
	Name                    string                    `json:"name"`
	Alias                   string                    `json:"alias"`
	DefaultOption           string                    `json:"default_option"`
	ActiveOption            string                    `json:"active_option"`
	ActiveModel             string                    `json:"active_model"`
	KeepWarm                bool                      `json:"keep_warm"`
	Switching               bool                      `json:"switching,omitempty"`
	SwitchingTo             string                    `json:"switching_to,omitempty"`
	SwitchingTargetModel    string                    `json:"switching_target_model,omitempty"`
	SwitchingPhase          string                    `json:"switching_phase,omitempty"`
	SwitchingSince          *time.Time                `json:"switching_since,omitempty"`
	SwitchingElapsedSeconds *float64                  `json:"switching_elapsed_seconds,omitempty"`
	SwitchingPhaseSeconds   *float64                  `json:"switching_phase_elapsed_seconds,omitempty"`
	ETASeconds              *float64                  `json:"eta_seconds,omitempty"`
	WakeBenchmark           *manager.WakeBenchmark    `json:"wake_benchmark,omitempty"`
	Options                 map[string]string         `json:"options"`
	ModelStates             map[string]modeModelState `json:"model_states,omitempty"`
}

type modeSetRequest struct {
	Option string `json:"option,omitempty"`
	Model  string `json:"model,omitempty"`
	Off    bool   `json:"off,omitempty"`
}

type modeAccessError struct {
	status     int
	message    string
	errType    string
	code       string
	retryAfter string
	details    map[string]any
}

func (p *Proxy) loadModeStateFile() map[string]string {
	if strings.TrimSpace(p.modeStateFile) == "" {
		return nil
	}
	data, err := os.ReadFile(p.modeStateFile)
	if err != nil {
		if !os.IsNotExist(err) {
			p.logger.Warn("failed to read mode state file; using defaults", "path", p.modeStateFile, "error", err)
		}
		return nil
	}
	var saved map[string]string
	if err := json.Unmarshal(data, &saved); err != nil {
		p.logger.Warn("failed to decode mode state file; using defaults", "path", p.modeStateFile, "error", err)
		return nil
	}
	return saved
}

func (p *Proxy) saveModeStateFile() {
	path := strings.TrimSpace(p.modeStateFile)
	if path == "" {
		return
	}
	p.modeMu.RLock()
	state := make(map[string]string, len(p.modes))
	for name, me := range p.modes {
		state[name] = me.activeOption
	}
	p.modeMu.RUnlock()

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		p.logger.Warn("failed to encode mode state file", "path", path, "error", err)
		return
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		p.logger.Warn("failed to create mode state directory", "dir", dir, "error", err)
		return
	}
	tmp, err := os.CreateTemp(dir, ".vramsched-modes-*.tmp")
	if err != nil {
		p.logger.Warn("failed to create temp mode state file", "path", path, "error", err)
		return
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		p.logger.Warn("failed to write mode state file", "path", path, "error", err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		p.logger.Warn("failed to close mode state file", "path", path, "error", err)
		return
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		p.logger.Warn("failed to commit mode state file", "path", path, "error", err)
	}
}

func (p *Proxy) initModes(defs []ModeDef) {
	saved := p.loadModeStateFile()
	for _, def := range defs {
		if def.Name == "" {
			continue
		}
		options := make(map[string]string, len(def.Options))
		for opt, target := range def.Options {
			options[opt] = target
		}
		alias := strings.TrimSpace(def.Alias)
		if alias == "" {
			alias = def.Name
		}
		active := def.Default
		if _, ok := options[active]; !ok {
			names := sortedOptionNames(options)
			if len(names) > 0 {
				active = names[0]
			}
		}

		// Reconcile initial active option:
		// 1. Persisted mode state file takes precedence if still valid.
		// 2. Otherwise, if exactly one option's model is already Active (e.g.
		//    adopted running k8s_pod after scheduler restart), match live state.
		if savedOpt, ok := saved[def.Name]; ok {
			if savedOpt == modeOptionOff {
				active = modeOptionOff
			} else if _, valid := options[savedOpt]; valid {
				active = savedOpt
			}
		} else if p.manager != nil {
			var liveOpts []string
			for _, opt := range sortedOptionNames(options) {
				if ms, ok := p.manager.ModelSnapshot(options[opt]); ok && ms.State == driver.StateActive {
					liveOpts = append(liveOpts, opt)
				}
			}
			if len(liveOpts) == 1 {
				active = liveOpts[0]
			}
		}

		p.modes[def.Name] = &modeEntry{
			name:          def.Name,
			alias:         alias,
			defaultOption: def.Default,
			options:       options,
			keepWarm:      def.KeepWarm,
			autoWake:      def.AutoWake,
			activeOption:  active,
		}
		p.modeIdentifiers[def.Name] = def.Name
		p.modeIdentifiers[alias] = def.Name
		for _, modelID := range options {
			p.modelToMode[modelID] = def.Name
		}
	}
}

func (p *Proxy) modeByIdentifierLocked(identifier string) *modeEntry {
	modeName, ok := p.modeIdentifiers[identifier]
	if !ok {
		return nil
	}
	return p.modes[modeName]
}

func (p *Proxy) snapshotModeLocked(me *modeEntry) modeSnapshot {
	options := make(map[string]string, len(me.options))
	for opt, target := range me.options {
		options[opt] = target
	}
	activeModel := ""
	if me.activeOption != "" && me.activeOption != modeOptionOff {
		activeModel = me.options[me.activeOption]
	}
	return modeSnapshot{
		name:           me.name,
		alias:          me.alias,
		defaultOption:  me.defaultOption,
		activeOption:   me.activeOption,
		activeModel:    activeModel,
		options:        options,
		keepWarm:       me.keepWarm,
		autoWake:       me.autoWake,
		switching:      me.switching,
		switchingTo:    me.switchingTo,
		switchingSince: me.switchingSince,
	}
}

// switchProgress describes an in-flight mode switch for status responses and
// switching error payloads. It never blocks on the manager.
type switchProgress struct {
	mode           string
	option         string
	targetModel    string
	phase          string
	since          time.Time
	elapsedSeconds float64
	phaseSeconds   float64
	etaSeconds     *float64
	benchmark      *manager.WakeBenchmark
}

func (p *Proxy) switchProgress(snap modeSnapshot) *switchProgress {
	if !snap.switching || snap.switchingSince.IsZero() {
		return nil
	}
	now := time.Now().UTC()
	elapsed := now.Sub(snap.switchingSince).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	pr := &switchProgress{
		mode:           snap.name,
		option:         snap.switchingTo,
		since:          snap.switchingSince,
		phase:          "switching",
		elapsedSeconds: elapsed,
		phaseSeconds:   elapsed,
	}
	if snap.switchingTo != "" && snap.switchingTo != modeOptionOff {
		pr.targetModel = snap.options[snap.switchingTo]
	}
	if pr.targetModel != "" && p.manager != nil {
		if ms, ok := p.manager.ModelSnapshot(pr.targetModel); ok {
			if ms.State != "" {
				pr.phase = string(ms.State)
			}
			if ms.TransitionPhase != "" {
				pr.phase = ms.TransitionPhase
			}
			wakeElapsed := 0.0
			if ms.TransitionStartedAt != nil {
				wakeElapsed = now.Sub(*ms.TransitionStartedAt).Seconds()
				if wakeElapsed < 0 {
					wakeElapsed = 0
				}
			}
			if ms.TransitionPhaseStartedAt != nil {
				pr.phaseSeconds = now.Sub(*ms.TransitionPhaseStartedAt).Seconds()
				if pr.phaseSeconds < 0 {
					pr.phaseSeconds = 0
				}
			} else {
				pr.phaseSeconds = wakeElapsed
			}
			pr.benchmark = ms.WakeBenchmark
			if ms.WakeBenchmark != nil {
				avg := ms.WakeBenchmark.AverageSeconds
				base := wakeElapsed
				if pr.phase == "warmup" && ms.WakeBenchmark.WarmupSamples > 0 && ms.WakeBenchmark.AverageWarmupSeconds > 0 {
					avg = ms.WakeBenchmark.AverageWarmupSeconds
					base = pr.phaseSeconds
				}
				if avg > 0 {
					eta := avg - base
					if eta < 0 {
						eta = 0
					}
					pr.etaSeconds = &eta
				}
			}
		}
	}
	return pr
}

func (pr *switchProgress) message() string {
	phase := pr.phase
	if phase == "" {
		phase = "switching"
	}
	target := fmt.Sprintf("%q", pr.option)
	if pr.targetModel != "" {
		target += fmt.Sprintf(" (%s)", pr.targetModel)
	}
	msg := fmt.Sprintf("mode %q is switching to %s; phase=%s", pr.mode, target, phase)
	msg += fmt.Sprintf(" elapsed=%.1fs phase_elapsed=%.1fs", pr.elapsedSeconds, pr.phaseSeconds)
	if pr.etaSeconds != nil {
		msg += fmt.Sprintf(" eta=%.0fs", *pr.etaSeconds)
	}
	msg += "; retry shortly"
	return msg
}

func (pr *switchProgress) details() map[string]any {
	out := map[string]any{
		"mode":                  pr.mode,
		"switching_to":          pr.option,
		"phase":                 pr.phase,
		"since":                 pr.since,
		"elapsed_seconds":       roundSeconds(pr.elapsedSeconds),
		"phase_elapsed_seconds": roundSeconds(pr.phaseSeconds),
	}
	if pr.targetModel != "" {
		out["target_model"] = pr.targetModel
	}
	if pr.etaSeconds != nil {
		out["eta_seconds"] = roundSeconds(*pr.etaSeconds)
	}
	if pr.benchmark != nil {
		bm := map[string]any{
			"samples":         pr.benchmark.Samples,
			"average_seconds": roundSeconds(pr.benchmark.AverageSeconds),
		}
		if pr.benchmark.WarmupSamples > 0 {
			bm["warmup_samples"] = pr.benchmark.WarmupSamples
			bm["average_warmup_seconds"] = roundSeconds(pr.benchmark.AverageWarmupSeconds)
		}
		out["benchmark"] = bm
	}
	return out
}

func roundSeconds(v float64) float64 {
	if v < 0 {
		v = 0
	}
	return float64(int64(v*10+0.5)) / 10
}

func (p *Proxy) modeSwitchingError(snap modeSnapshot) *modeAccessError {
	merr := &modeAccessError{
		status:     http.StatusServiceUnavailable,
		message:    fmt.Sprintf("mode %q is switching to %q; retry shortly", snap.name, snap.switchingTo),
		errType:    "service_unavailable",
		code:       "mode_switching",
		retryAfter: "5",
	}
	if pr := p.switchProgress(snap); pr != nil {
		merr.message = pr.message()
		merr.details = pr.details()
	}
	return merr
}

func (p *Proxy) lookupMode(identifier string) (modeSnapshot, bool) {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	me := p.modeByIdentifierLocked(identifier)
	if me == nil {
		return modeSnapshot{}, false
	}
	return p.snapshotModeLocked(me), true
}

// IsModelIdleExempt reports whether modelID is currently the active model of a
// keep_warm mode and should be skipped by idle-TTL eviction.
func (p *Proxy) IsModelIdleExempt(modelID string) bool {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	modeName, ok := p.modelToMode[modelID]
	if !ok {
		return false
	}
	me := p.modes[modeName]
	if me == nil || !me.keepWarm || me.activeOption == modeOptionOff {
		return false
	}
	return me.options[me.activeOption] == modelID
}

const (
	autoWakeInitialBackoff = 10 * time.Second
	autoWakeMaxBackoff     = 2 * time.Minute
)

// AutoWakeModes wakes the active option of every mode configured with
// auto_wake: true (skipping modes that are currently off). A wake that fails
// for a transient reason (for example a pod still terminating and holding its
// ResourceQuota request, or capacity being reclaimed) is retried with capped
// exponential backoff instead of being logged once and forgotten. Each retry
// re-reads the mode: switching the mode off or to another option cancels it.
func (p *Proxy) AutoWakeModes(ctx context.Context) {
	for _, snap := range p.modeListSnapshots() {
		if !snap.autoWake || snap.activeOption == modeOptionOff || snap.activeModel == "" {
			continue
		}
		if !p.manager.HasModel(snap.activeModel) {
			continue
		}
		if ms, ok := p.manager.ModelSnapshot(snap.activeModel); ok && ms.State == driver.StateActive {
			continue
		}
		p.logger.Info("auto-waking active mode model", "mode", snap.name, "option", snap.activeOption, "model", snap.activeModel)
		if err := p.manager.Wake(ctx, snap.activeModel, manager.PriorityInteractive); err != nil {
			p.logger.Warn("auto-wake mode model failed; retrying with backoff", "mode", snap.name, "option", snap.activeOption, "model", snap.activeModel, "error", err, "retry_in", autoWakeInitialBackoff.String())
			go p.retryAutoWakeMode(ctx, snap.name)
		}
	}
}

// retryAutoWakeMode retries waking a mode's active option until it is Active,
// the mode stops wanting auto-wake (off or option changed/unset), or ctx ends.
func (p *Proxy) retryAutoWakeMode(ctx context.Context, modeName string) {
	backoff := autoWakeInitialBackoff
	for {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		snap, ok := p.modeSnapshotByName(modeName)
		if !ok || !snap.autoWake || snap.activeOption == modeOptionOff || snap.activeModel == "" {
			return
		}
		if !p.manager.HasModel(snap.activeModel) {
			return
		}
		if ms, ok := p.manager.ModelSnapshot(snap.activeModel); ok && ms.State == driver.StateActive {
			return
		}
		if err := p.manager.Wake(ctx, snap.activeModel, manager.PriorityInteractive); err != nil {
			p.logger.Warn("auto-wake mode model retry failed", "mode", snap.name, "option", snap.activeOption, "model", snap.activeModel, "error", err, "retry_in", backoff.String())
		} else {
			p.logger.Info("auto-wake mode model became active after retry", "mode", snap.name, "option", snap.activeOption, "model", snap.activeModel)
			return
		}
		if backoff < autoWakeMaxBackoff {
			backoff *= 2
			if backoff > autoWakeMaxBackoff {
				backoff = autoWakeMaxBackoff
			}
		}
	}
}

func (p *Proxy) modeSnapshotByName(name string) (modeSnapshot, bool) {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	me := p.modes[name]
	if me == nil {
		return modeSnapshot{}, false
	}
	return p.snapshotModeLocked(me), true
}

// resolveRequestModel resolves static aliases and mode aliases and enforces
// mode invariants:
//   - requests arriving while a mode is switching fail fast with 503 Retry-After
//   - requests targeting an off mode fail fast with 503 Retry-After
//   - direct requests for an inactive option of a mode are rejected with 409
func (p *Proxy) resolveRequestModel(requested string) (string, *modeAccessError) {
	return p.resolveRequestModelWithMaps(requested, p.loadConfigMaps())
}

func (p *Proxy) resolveRequestModelWithMaps(requested string, cm *configMaps) (string, *modeAccessError) {
	if cm != nil && cm.modelAliases != nil {
		if canonical, ok := cm.modelAliases[requested]; ok {
			requested = canonical
		}
	}

	p.modeMu.RLock()
	defer p.modeMu.RUnlock()

	if me := p.modeByIdentifierLocked(requested); me != nil {
		if me.switching {
			return "", p.modeSwitchingError(p.snapshotModeLocked(me))
		}
		if me.activeOption == modeOptionOff || me.options[me.activeOption] == "" {
			return "", &modeAccessError{
				status:     http.StatusServiceUnavailable,
				message:    fmt.Sprintf("mode %q is off; switch it on before sending requests", me.name),
				errType:    "service_unavailable",
				code:       "mode_off",
				retryAfter: "5",
				details:    map[string]any{"mode": me.name},
			}
		}
		return me.options[me.activeOption], nil
	}

	if modeName, ok := p.modelToMode[requested]; ok {
		me := p.modes[modeName]
		if me != nil {
			if me.switching {
				return "", p.modeSwitchingError(p.snapshotModeLocked(me))
			}
			if me.activeOption == modeOptionOff {
				return "", &modeAccessError{
					status:     http.StatusServiceUnavailable,
					message:    fmt.Sprintf("mode %q is off; switch it on before sending requests", me.name),
					errType:    "service_unavailable",
					code:       "mode_off",
					retryAfter: "5",
					details:    map[string]any{"mode": me.name},
				}
			}
			activeModel := me.options[me.activeOption]
			if activeModel != requested {
				return "", &modeAccessError{
					status:  http.StatusConflict,
					message: fmt.Sprintf("model %q is not the active option of mode %q (active: %q)", requested, me.name, me.activeOption),
					errType: "conflict",
					code:    "mode_inactive_model",
					details: map[string]any{
						"mode":            me.name,
						"requested_model": requested,
						"active_option":   me.activeOption,
						"active_model":    activeModel,
					},
				}
			}
		}
	}

	return requested, nil
}

func writeModeAccessError(w http.ResponseWriter, merr *modeAccessError) {
	writeAPIErrorDetails(w, merr.status, merr.message, merr.errType, merr.code, merr.retryAfter, merr.details)
}

func (p *Proxy) modeListSnapshots() []modeSnapshot {
	p.modeMu.RLock()
	names := make([]string, 0, len(p.modes))
	for name := range p.modes {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]modeSnapshot, 0, len(names))
	for _, name := range names {
		out = append(out, p.snapshotModeLocked(p.modes[name]))
	}
	p.modeMu.RUnlock()
	return out
}

func (p *Proxy) buildModeStatus(snap modeSnapshot) modeStatus {
	st := modeStatus{
		Name:          snap.name,
		Alias:         snap.alias,
		DefaultOption: snap.defaultOption,
		ActiveOption:  snap.activeOption,
		ActiveModel:   snap.activeModel,
		KeepWarm:      snap.keepWarm,
		Switching:     snap.switching,
		SwitchingTo:   snap.switchingTo,
		Options:       snap.options,
		ModelStates:   make(map[string]modeModelState),
	}
	if pr := p.switchProgress(snap); pr != nil {
		st.SwitchingTargetModel = pr.targetModel
		st.SwitchingPhase = pr.phase
		since := pr.since
		st.SwitchingSince = &since
		elapsed := roundSeconds(pr.elapsedSeconds)
		st.SwitchingElapsedSeconds = &elapsed
		phaseElapsed := roundSeconds(pr.phaseSeconds)
		st.SwitchingPhaseSeconds = &phaseElapsed
		st.ETASeconds = pr.etaSeconds
		st.WakeBenchmark = pr.benchmark
	}
	seenModels := map[string]bool{}
	for _, modelID := range snap.options {
		if seenModels[modelID] {
			continue
		}
		seenModels[modelID] = true
		ms, ok := p.manager.ModelSnapshot(modelID)
		if !ok {
			continue
		}
		st.ModelStates[modelID] = modeModelState{
			ID:       ms.ID,
			State:    string(ms.State),
			InFlight: ms.InFlight,
			Pinned:   ms.Pinned,
			GPU:      ms.GPU,
		}
	}
	return st
}

func (p *Proxy) modeObject(id string, snap modeSnapshot) map[string]any {
	st := p.buildModeStatus(snap)
	state := string(driver.StateUnloaded)
	if snap.activeModel != "" {
		if ms, ok := st.ModelStates[snap.activeModel]; ok && ms.State != "" {
			state = ms.State
		}
	}
	options := snap.options
	modelStates := st.ModelStates
	if p.hideInactiveModeModels {
		// D28: only expose the active option and its model state.
		filtered := make(map[string]string, 1)
		filteredStates := make(map[string]modeModelState, 1)
		if snap.activeOption != modeOptionOff && snap.activeModel != "" {
			filtered[snap.activeOption] = snap.activeModel
			if ms, ok := st.ModelStates[snap.activeModel]; ok {
				filteredStates[snap.activeModel] = ms
			}
		}
		options = filtered
		modelStates = filteredStates
	}
	obj := map[string]any{
		"id":            id,
		"object":        "model",
		"created":       0,
		"owned_by":      "vramsched",
		"state":         state,
		"pinned":        false,
		"mode":          snap.name,
		"alias":         snap.alias,
		"active_option": snap.activeOption,
		"active_model":  snap.activeModel,
		"keep_warm":     snap.keepWarm,
		"options":       options,
		"model_states":  modelStates,
	}
	if snap.switching {
		obj["switching"] = true
		obj["switching_to"] = snap.switchingTo
	}
	return obj
}

func (p *Proxy) modeListObjects() []map[string]any {
	snaps := p.modeListSnapshots()
	out := make([]map[string]any, 0, len(snaps))
	for _, snap := range snaps {
		out = append(out, p.modeObject(snap.alias, snap))
	}
	return out
}

func (p *Proxy) modePublicObject(requested string) (map[string]any, bool) {
	snap, ok := p.lookupMode(requested)
	if !ok {
		return nil, false
	}
	return p.modeObject(requested, snap), true
}

func (p *Proxy) registerModeRoutes(mux *http.ServeMux) {
	admin := p.requireAdminAuth
	mux.Handle("GET /api/v1/modes", admin(http.HandlerFunc(p.handleModesList)))
	mux.Handle("GET /api/v1/modes/{name}", admin(http.HandlerFunc(p.handleModeGet)))
	mux.Handle("POST /api/v1/modes/{name}", admin(http.HandlerFunc(p.handleModeSet)))
}

func (p *Proxy) handleModesList(w http.ResponseWriter, _ *http.Request) {
	snaps := p.modeListSnapshots()
	data := make([]modeStatus, 0, len(snaps))
	for _, snap := range snaps {
		data = append(data, p.buildModeStatus(snap))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   data,
	})
}

func (p *Proxy) handleModeGet(w http.ResponseWriter, r *http.Request) {
	snap, ok := p.lookupMode(r.PathValue("name"))
	if !ok {
		writeJSONError(w, http.StatusNotFound, "mode not found", "not_found")
		return
	}
	writeJSON(w, http.StatusOK, p.buildModeStatus(snap))
}

func sortedOptionNames(options map[string]string) []string {
	names := make([]string, 0, len(options))
	for opt := range options {
		names = append(names, opt)
	}
	sort.Strings(names)
	return names
}

func (p *Proxy) handleModeSet(w http.ResponseWriter, r *http.Request) {
	if len(p.modes) == 0 {
		writeJSONError(w, http.StatusNotFound, "modes are not configured", "not_found")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var req modeSetRequest
	if err := decodeStrictJSON(r.Body, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid mode switch request: "+err.Error(), "invalid_request_error")
		return
	}
	req.Option = strings.TrimSpace(req.Option)
	req.Model = strings.TrimSpace(req.Model)
	if req.Off {
		if req.Option != "" && !strings.EqualFold(req.Option, modeOptionOff) {
			writeJSONError(w, http.StatusBadRequest, "provide either \"off\": true or an \"option\"", "invalid_request_error")
			return
		}
		if req.Model != "" {
			writeJSONError(w, http.StatusBadRequest, "provide either \"off\": true or a \"model\"", "invalid_request_error")
			return
		}
		req.Option = modeOptionOff
	}
	if req.Option == "" && req.Model == "" {
		writeJSONError(w, http.StatusBadRequest, "one of \"option\", \"model\", or \"off\": true is required", "invalid_request_error")
		return
	}

	p.modeOpMu.Lock()
	defer p.modeOpMu.Unlock()

	snap, ok := p.lookupMode(r.PathValue("name"))
	if !ok {
		writeJSONError(w, http.StatusNotFound, "mode not found", "not_found")
		return
	}
	optNames := sortedOptionNames(snap.options)

	turningOff := strings.EqualFold(req.Option, modeOptionOff)
	selectedOption := req.Option
	targetModel := ""
	if turningOff {
		if req.Model != "" {
			writeJSONError(w, http.StatusBadRequest, "provide only one of \"option\" or \"model\"", "invalid_request_error")
			return
		}
		selectedOption = modeOptionOff
	} else if selectedOption != "" {
		if req.Model != "" {
			writeJSONError(w, http.StatusBadRequest, "provide only one of \"option\" or \"model\"", "invalid_request_error")
			return
		}
		targetModel, ok = snap.options[selectedOption]
		if !ok {
			writeJSONError(w, http.StatusBadRequest,
				"unknown option \""+selectedOption+"\"; valid options: "+strings.Join(append(optNames, modeOptionOff), ", "),
				"invalid_request_error")
			return
		}
	} else {
		for _, opt := range optNames {
			if snap.options[opt] == req.Model {
				selectedOption = opt
				targetModel = req.Model
				break
			}
		}
		if targetModel == "" {
			writeJSONError(w, http.StatusBadRequest,
				"model \""+req.Model+"\" is not an option of mode \""+snap.name+"\"; valid options: "+strings.Join(append(optNames, modeOptionOff), ", "),
				"invalid_request_error")
			return
		}
	}
	if !turningOff && !p.manager.HasModel(targetModel) {
		writeJSONError(w, http.StatusBadRequest, "model \""+targetModel+"\" is not hosted locally", "invalid_request_error")
		return
	}

	// Gate incoming requests on this mode before checking in-flight counts so
	// no new request can sneak in and re-wake an evicted model during the swap.
	p.modeMu.Lock()
	if me := p.modes[snap.name]; me != nil {
		me.switching = true
		me.switchingTo = selectedOption
		me.switchingSince = time.Now().UTC()
	}
	p.modeMu.Unlock()
	defer func() {
		p.modeMu.Lock()
		if me := p.modes[snap.name]; me != nil {
			me.switching = false
			me.switchingTo = ""
			me.switchingSince = time.Time{}
		}
		p.modeMu.Unlock()
	}()

	// Pre-check every model that must be switched out so a conflict never
	// leaves the mode half-switched.
	for _, opt := range optNames {
		modelID := snap.options[opt]
		if !turningOff && modelID == targetModel {
			continue
		}
		ms, exists := p.manager.ModelSnapshot(modelID)
		if !exists {
			continue
		}
		if ms.Pinned {
			writeJSONError(w, http.StatusConflict, "model \""+modelID+"\" is pinned and cannot be switched out", "conflict")
			return
		}
		if ms.InFlight > 0 {
			writeJSONError(w, http.StatusConflict, "model \""+modelID+"\" has in-flight requests; retry after they finish", "conflict")
			return
		}
		if ms.Transition != "" {
			writeJSONError(w, http.StatusConflict, "model \""+modelID+"\" has a transition in progress", "conflict")
			return
		}
	}

	// Evict every other option's model before waking the selected one; they
	// are mutually exclusive on the same GPU(s).
	for _, opt := range optNames {
		modelID := snap.options[opt]
		if !turningOff && modelID == targetModel {
			continue
		}
		ms, exists := p.manager.ModelSnapshot(modelID)
		if !exists || ms.State == driver.StateUnloaded {
			continue
		}
		if err := p.manager.Evict(r.Context(), modelID, driver.StateUnloaded); err != nil {
			p.writeModelControlError(w, err)
			return
		}
	}

	if !turningOff {
		if err := p.manager.Wake(r.Context(), targetModel, manager.PriorityInteractive); err != nil {
			p.writeAcquireError(w, r, targetModel, err)
			return
		}
	}

	p.modeMu.Lock()
	if me := p.modes[snap.name]; me != nil {
		me.activeOption = selectedOption
		me.switching = false
		me.switchingTo = ""
		me.switchingSince = time.Time{}
	}
	p.modeMu.Unlock()

	p.saveModeStateFile()

	updatedSnap, _ := p.lookupMode(snap.name)
	writeJSON(w, http.StatusOK, p.buildModeStatus(updatedSnap))
}
