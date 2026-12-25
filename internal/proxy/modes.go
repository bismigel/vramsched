package proxy

import (
	"net/http"
	"sort"
	"strings"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
)

// ModeDef describes a switchable group of mutually exclusive models.
type ModeDef struct {
	Name    string
	Alias   string
	Default string
	Options map[string]string // option name -> model id
}

type modeEntry struct {
	name          string
	alias         string
	defaultOption string
	options       map[string]string
	activeOption  string
}

type modeSnapshot struct {
	name          string
	alias         string
	defaultOption string
	activeOption  string
	activeModel   string
	options       map[string]string
}

type modeModelState struct {
	ID       string `json:"id"`
	State    string `json:"state"`
	InFlight int64  `json:"in_flight"`
	Pinned   bool   `json:"pinned"`
	GPU      string `json:"gpu,omitempty"`
}

type modeStatus struct {
	Name          string                    `json:"name"`
	Alias         string                    `json:"alias"`
	DefaultOption string                    `json:"default_option"`
	ActiveOption  string                    `json:"active_option"`
	ActiveModel   string                    `json:"active_model"`
	Options       map[string]string         `json:"options"`
	ModelStates   map[string]modeModelState `json:"model_states,omitempty"`
}

type modeSetRequest struct {
	Option string `json:"option,omitempty"`
	Model  string `json:"model,omitempty"`
}

func (p *Proxy) initModes(defs []ModeDef) {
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
			names := make([]string, 0, len(options))
			for opt := range options {
				names = append(names, opt)
			}
			sort.Strings(names)
			if len(names) > 0 {
				active = names[0]
			}
		}
		p.modes[def.Name] = &modeEntry{
			name:          def.Name,
			alias:         alias,
			defaultOption: def.Default,
			options:       options,
			activeOption:  active,
		}
		p.modeIdentifiers[def.Name] = def.Name
		p.modeIdentifiers[alias] = def.Name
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
	return modeSnapshot{
		name:          me.name,
		alias:         me.alias,
		defaultOption: me.defaultOption,
		activeOption:  me.activeOption,
		activeModel:   me.options[me.activeOption],
		options:       options,
	}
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
		Options:       snap.options,
		ModelStates:   make(map[string]modeModelState),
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
	state := ""
	if ms, ok := st.ModelStates[snap.activeModel]; ok {
		state = ms.State
	}
	if state == "" {
		state = string(driver.StateUnloaded)
	}
	return map[string]any{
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
		"options":       snap.options,
		"model_states":  st.ModelStates,
	}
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
	if req.Option == "" && req.Model == "" {
		writeJSONError(w, http.StatusBadRequest, "one of \"option\" or \"model\" is required", "invalid_request_error")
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

	selectedOption := req.Option
	targetModel := ""
	if selectedOption != "" {
		if req.Model != "" {
			writeJSONError(w, http.StatusBadRequest, "provide only one of \"option\" or \"model\"", "invalid_request_error")
			return
		}
		targetModel, ok = snap.options[selectedOption]
		if !ok {
			writeJSONError(w, http.StatusBadRequest,
				"unknown option \""+selectedOption+"\"; valid options: "+strings.Join(optNames, ", "),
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
				"model \""+req.Model+"\" is not an option of mode \""+snap.name+"\"; valid options: "+strings.Join(optNames, ", "),
				"invalid_request_error")
			return
		}
	}
	if !p.manager.HasModel(targetModel) {
		writeJSONError(w, http.StatusBadRequest, "model \""+targetModel+"\" is not hosted locally", "invalid_request_error")
		return
	}

	// Pre-check every model that must be switched out so a conflict never
	// leaves the mode half-switched.
	for _, opt := range optNames {
		modelID := snap.options[opt]
		if modelID == targetModel {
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
		if modelID == targetModel {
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

	if err := p.manager.Wake(r.Context(), targetModel, manager.PriorityInteractive); err != nil {
		p.writeAcquireError(w, r, targetModel, err)
		return
	}

	p.modeMu.Lock()
	if me := p.modes[snap.name]; me != nil {
		me.activeOption = selectedOption
	}
	p.modeMu.Unlock()

	updatedSnap, _ := p.lookupMode(snap.name)
	writeJSON(w, http.StatusOK, p.buildModeStatus(updatedSnap))
}
