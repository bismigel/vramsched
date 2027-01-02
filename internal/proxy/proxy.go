package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/proxy/ui"
	"github.com/bismigel/vramsched/internal/scheduler"
	"github.com/bismigel/vramsched/internal/telemetry"
)

// Options configures the HTTP proxy and management endpoints.
type Options struct {
	Manager                *manager.Manager
	Leases                 *lease.Manager
	Registry               *cluster.Registry
	Telemetry              telemetry.Collector
	Metrics                *obs.Metrics
	Logger                 *slog.Logger
	ModelSelector          map[string]map[string]string
	ModelVRAM              map[string]int64
	ModelAliases           map[string]string // alias -> canonical model id
	ModelUpstream          map[string]string // canonical model id -> upstream "model" field
	ModelGPU               map[string]string // canonical model id -> configured GPU spec
	ModelPinned            map[string]bool
	ModelAPIKey            map[string]string // canonical model id -> backend bearer token
	ModelDefaultParams     map[string]map[string]any
	Modes                  []ModeDef
	Routes                 map[string]RouteConfig
	ModeStateFile          string
	SafetyMarginMB         int64
	MaxJSONBodyBytes       int64
	MaxMultipartBodyBytes  int64
	CentralOnly            bool
	Auth                   AuthOptions
	MetricsPath            string
	SSEKeepaliveInterval   time.Duration
	MaxQueueDepth          int
	Demo                   bool
	HideInactiveModeModels bool
}

// Proxy serves the OpenAI-compatible gateway, status, telemetry, metrics, and
// GPU lease APIs.
type Proxy struct {
	manager                *manager.Manager
	leases                 *lease.Manager
	registry               *cluster.Registry
	telemetry              telemetry.Collector
	metrics                *obs.Metrics
	logger                 *slog.Logger
	cfgMaps                atomic.Pointer[configMaps]
	safetyMarginMB         int64
	maxJSONBody            int64
	maxMultipartBody       int64
	centralOnly            bool
	auth                   AuthOptions
	metricsPath            string
	sseKeepaliveInterval   time.Duration
	maxQueueDepth          int
	demo                   bool
	hideInactiveModeModels bool
	transport              http.RoundTripper
	client                 *http.Client

	remoteMu       sync.Mutex
	remoteInFlight map[string]int

	remoteLeaseMu sync.RWMutex
	remoteLeases  map[string]remoteLeaseRef

	reloaderMu sync.RWMutex
	reloader   Reloader

	modes           map[string]*modeEntry
	modeIdentifiers map[string]string
	modelToMode     map[string]string
	modeStateFile   string
	modeMu          sync.RWMutex
	modeOpMu        sync.Mutex
}

// New constructs a Proxy.
func New(opts Options) *Proxy {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metricsPath := opts.MetricsPath
	if !strings.HasPrefix(metricsPath, "/") || len(metricsPath) < 2 {
		metricsPath = "/metrics"
	}
	maxJSON := opts.MaxJSONBodyBytes
	if maxJSON <= 0 {
		maxJSON = defaultMaxJSONBodyBytes
	}
	maxMultipart := opts.MaxMultipartBodyBytes
	if maxMultipart <= 0 {
		maxMultipart = defaultMaxMultipartBodyBytes
	}
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 32
	transport.IdleConnTimeout = 90 * time.Second
	transport.ResponseHeaderTimeout = 0 // long TTFT / SSE streams must not time out

	p := &Proxy{
		metricsPath:            metricsPath,
		sseKeepaliveInterval:   opts.SSEKeepaliveInterval,
		maxQueueDepth:          opts.MaxQueueDepth,
		manager:                opts.Manager,
		leases:                 opts.Leases,
		registry:               opts.Registry,
		telemetry:              opts.Telemetry,
		metrics:                opts.Metrics,
		logger:                 logger,
		safetyMarginMB:         opts.SafetyMarginMB,
		maxJSONBody:            maxJSON,
		maxMultipartBody:       maxMultipart,
		centralOnly:            opts.CentralOnly,
		auth:                   opts.Auth,
		transport:              transport,
		client:                 &http.Client{Transport: transport, Timeout: 5 * time.Minute},
		remoteInFlight:         make(map[string]int),
		remoteLeases:           make(map[string]remoteLeaseRef),
		modes:                  make(map[string]*modeEntry),
		modeIdentifiers:        make(map[string]string),
		modelToMode:            make(map[string]string),
		modeStateFile:          opts.ModeStateFile,
		demo:                   opts.Demo,
		hideInactiveModeModels: opts.HideInactiveModeModels,
	}
	p.cfgMaps.Store(configMapsFromOptions(opts))
	p.initModes(opts.Modes)
	return p
}

// Handler returns the full HTTP handler with all routes registered.
func (p *Proxy) Handler() http.Handler {
	mux := http.NewServeMux()
	// Public endpoints: Kubernetes probes and Prometheus scraper.
	mux.HandleFunc("GET /healthz", p.handleHealthz)
	if p.metrics != nil {
		leaseCount := func() int {
			if p.leases == nil {
				return 0
			}
			return p.leases.Count()
		}
		mux.Handle("GET "+p.metricsPath, p.metrics.Handler(p.manager.ModelStates, leaseCount))
	}

	admin := p.requireAdminAuth
	mux.Handle("GET /status", admin(http.HandlerFunc(p.handleStatus)))
	mux.Handle("GET /debug/telemetry", admin(http.HandlerFunc(p.handleDebugTelemetry)))

	infer := p.requireInferenceAuth
	mux.Handle("GET /v1/models", infer(http.HandlerFunc(p.handleModels)))
	mux.Handle("GET /v1/models/{id}", infer(http.HandlerFunc(p.handleModelGet)))
	for _, path := range []string{
		"/v1/chat/completions",
		"/v1/embeddings",
		"/v1/audio/transcriptions",
		"/v1/audio/speech",
		"/v1/audio/translations",
		"/v1/completions",
		"/v1/responses",
		"/v1/rerank",
	} {
		mux.Handle("POST "+path, infer(http.HandlerFunc(p.handleModelRequest)))
	}
	p.registerLeaseRoutes(mux)
	p.registerClusterRoutes(mux)
	p.registerAdminModelRoutes(mux)
	p.registerModeRoutes(mux)
	p.registerReloadRoutes(mux)
	ui.RegisterRoutes(mux)
	return obs.HTTPMiddleware(mux)
}

func (p *Proxy) registerAdminModelRoutes(mux *http.ServeMux) {
	admin := p.requireAdminAuth
	mux.Handle("POST /api/v1/models/{id}/wake", admin(http.HandlerFunc(p.handleModelWake)))
	mux.Handle("POST /api/v1/models/{id}/sleep", admin(http.HandlerFunc(p.handleModelSleep)))
	mux.Handle("POST /api/v1/models/{id}/unload", admin(http.HandlerFunc(p.handleModelUnload)))
}

func (p *Proxy) canonicalModel(requested string) string {
	return p.canonicalModelWithMaps(requested, p.loadConfigMaps())
}

func (p *Proxy) canonicalModelWithMaps(requested string, cm *configMaps) string {
	if cm != nil && cm.modelAliases != nil {
		if canonical, ok := cm.modelAliases[requested]; ok {
			return canonical
		}
	}
	p.modeMu.RLock()
	if me := p.modeByIdentifierLocked(requested); me != nil {
		model := ""
		if me.activeOption != modeOptionOff {
			model = me.options[me.activeOption]
		}
		p.modeMu.RUnlock()
		return model
	}
	p.modeMu.RUnlock()
	return requested
}

func (p *Proxy) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

type statusResponse struct {
	Models         []manager.ModelSnapshot `json:"models"`
	Telemetry      telemetry.Snapshot      `json:"telemetry"`
	ActiveLeases   []lease.Lease           `json:"active_leases"`
	LeaseCount     int                     `json:"lease_count"`
	ReservedVRAMMB int64                   `json:"reserved_vram_mb"`
	Nodes          []cluster.Node          `json:"nodes,omitempty"`
	Demo           bool                    `json:"demo,omitempty"`
}

func (p *Proxy) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	resp := statusResponse{
		Models: p.manager.Snapshots(),
		Demo:   p.demo,
	}
	if p.telemetry != nil {
		if snap, err := p.telemetry.Collect(ctx); err == nil {
			resp.Telemetry = snap
		} else {
			p.logger.Debug("status telemetry unavailable", "error", err)
		}
	}
	if p.leases != nil {
		resp.ActiveLeases = p.leases.List()
		resp.LeaseCount = len(resp.ActiveLeases)
		resp.ReservedVRAMMB = p.leases.ReservedVRAMMB()
	}
	if p.registry != nil {
		resp.Nodes = p.registry.List()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (p *Proxy) handleDebugTelemetry(w http.ResponseWriter, r *http.Request) {
	if p.telemetry == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "telemetry collector is not configured", "server_error")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	snap, err := p.telemetry.Collect(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error": map[string]string{"message": err.Error(), "type": "telemetry_error"},
		})
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (p *Proxy) aliasesFor(canonical string) []string {
	return aliasesFromMaps(p.loadConfigMaps(), canonical)
}

func aliasesFromMaps(cm *configMaps, canonical string) []string {
	if cm == nil || len(cm.modelAliases) == 0 {
		return nil
	}
	var out []string
	for alias, target := range cm.modelAliases {
		if target == canonical {
			out = append(out, alias)
		}
	}
	sort.Strings(out)
	return out
}

func (p *Proxy) modelObject(id string, state string, pinned bool, gpu string, aliases []string) map[string]any {
	obj := map[string]any{
		"id":       id,
		"object":   "model",
		"created":  0,
		"owned_by": "vramsched",
		"state":    state,
		"pinned":   pinned,
	}
	if gpu != "" {
		obj["gpu"] = gpu
	}
	if len(aliases) > 0 {
		obj["aliases"] = aliases
	}
	return obj
}

// inactiveModeOptionModels returns the set of model IDs that are options of
// a mode but not the currently active option. When hideInactiveModeModels is
// enabled, these are filtered from /v1/models so clients only see the stable
// mode alias and the active option model.
func (p *Proxy) inactiveModeOptionModels() map[string]bool {
	p.modeMu.RLock()
	defer p.modeMu.RUnlock()
	out := make(map[string]bool, len(p.modelToMode))
	for modelID, modeName := range p.modelToMode {
		me := p.modes[modeName]
		if me == nil {
			continue
		}
		activeModel := ""
		if me.activeOption != modeOptionOff {
			activeModel = me.options[me.activeOption]
		}
		if modelID != activeModel {
			out[modelID] = true
		}
	}
	return out
}

func (p *Proxy) handleModels(w http.ResponseWriter, _ *http.Request) {
	cm := p.loadConfigMaps()
	hidden := map[string]bool(nil)
	if p.hideInactiveModeModels {
		hidden = p.inactiveModeOptionModels()
	}
	snaps := p.manager.Snapshots()
	data := make([]map[string]any, 0, len(snaps))
	seen := make(map[string]bool, len(snaps))
	states := make(map[string]string, len(snaps))
	pins := make(map[string]bool, len(snaps))
	for _, s := range snaps {
		if hidden[s.ID] {
			continue
		}
		seen[s.ID] = true
		states[s.ID] = string(s.State)
		pins[s.ID] = s.Pinned
		data = append(data, p.modelObject(s.ID, string(s.State), s.Pinned, s.GPU, aliasesFromMaps(cm, s.ID)))
	}
	// Include aliases as servable model entries.
	if len(cm.modelAliases) > 0 {
		aliases := make([]string, 0, len(cm.modelAliases))
		for alias := range cm.modelAliases {
			aliases = append(aliases, alias)
		}
		sort.Strings(aliases)
		for _, alias := range aliases {
			canonical := cm.modelAliases[alias]
			if seen[alias] || hidden[canonical] {
				continue
			}
			seen[alias] = true
			state := states[canonical]
			if state == "" {
				state = string(driver.StateUnloaded)
			}
			data = append(data, map[string]any{
				"id":       alias,
				"object":   "model",
				"created":  0,
				"owned_by": "vramsched",
				"state":    state,
				"pinned":   pins[canonical],
				"alias_of": canonical,
			})
		}
	}
	for _, obj := range p.modeListObjects() {
		id := obj["id"].(string)
		if seen[id] {
			continue
		}
		seen[id] = true
		data = append(data, obj)
	}
	routeNames := make([]string, 0, len(cm.routes))
	for name := range cm.routes {
		routeNames = append(routeNames, name)
	}
	sort.Strings(routeNames)
	for _, name := range routeNames {
		if seen[name] {
			continue
		}
		seen[name] = true
		data = append(data, routeObject(name, cm.routes[name]))
	}
	if p.registry != nil {
		for _, node := range p.registry.List() {
			for modelID, state := range node.Models {
				if seen[modelID] || hidden[modelID] {
					continue
				}
				seen[modelID] = true
				pinned := cm.modelPinned != nil && cm.modelPinned[modelID]
				data = append(data, map[string]any{
					"id":       modelID,
					"object":   "model",
					"created":  0,
					"owned_by": "vramsched-node/" + node.NodeID,
					"state":    state,
					"pinned":   pinned,
				})
			}
		}
	}
	sort.Slice(data, func(i, j int) bool {
		return data[i]["id"].(string) < data[j]["id"].(string)
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   data,
	})
}

func (p *Proxy) handleModelGet(w http.ResponseWriter, r *http.Request) {
	requested := r.PathValue("id")
	cm := p.loadConfigMaps()
	if obj, ok := routePublicObject(requested, cm); ok {
		writeJSON(w, http.StatusOK, obj)
		return
	}
	if obj, ok := p.modePublicObject(requested); ok {
		writeJSON(w, http.StatusOK, obj)
		return
	}
	canonical := p.canonicalModelWithMaps(requested, cm)
	if snap, ok := p.manager.ModelSnapshot(canonical); ok {
		obj := p.modelObject(canonical, string(snap.State), snap.Pinned, snap.GPU, aliasesFromMaps(cm, canonical))
		if requested != canonical {
			obj["id"] = requested
			obj["alias_of"] = canonical
		}
		writeJSON(w, http.StatusOK, obj)
		return
	}
	if p.registry != nil {
		for _, node := range p.registry.List() {
			if state, ok := node.Models[canonical]; ok {
				pinned := cm.modelPinned != nil && cm.modelPinned[canonical]
				obj := p.modelObject(canonical, state, pinned, "", aliasesFromMaps(cm, canonical))
				obj["owned_by"] = "vramsched-node/" + node.NodeID
				if requested != canonical {
					obj["id"] = requested
					obj["alias_of"] = canonical
				}
				writeJSON(w, http.StatusOK, obj)
				return
			}
		}
	}
	writeJSONError(w, http.StatusNotFound, "model \""+requested+"\" not found", "model_not_found")
}

func (p *Proxy) handleModelRequest(w http.ResponseWriter, r *http.Request) {
	pri := manager.ParsePriority(r.Header.Get("X-GPU-Priority"))
	holder := r.Header.Get("X-GPU-Holder")
	rec := &trackingResponseWriter{ResponseWriter: w}
	w = rec
	metricModel := ""
	defer func() {
		if p.metrics != nil && metricModel != "" {
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			p.metrics.ObserveRequest(metricModel, pri.String(), status)
		}
	}()

	var (
		model   string
		stream  bool
		err     error
		cleanup = func() {}
	)
	isMultipart := r.URL.Path == "/v1/audio/transcriptions" || r.URL.Path == "/v1/audio/translations"
	if isMultipart {
		model, cleanup, err = PeekMultipartModelWithLimit(r, p.maxMultipartBody)
	} else {
		model, stream, err = PeekJSONModelWithLimit(r, p.maxJSONBody)
	}
	defer cleanup()
	if err != nil {
		if errors.Is(err, ErrBodyTooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, err.Error(), "invalid_request_error", "request_too_large", "")
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
		return
	}
	if model == "" {
		writeJSONError(w, http.StatusBadRequest, "request body must include a non-empty \"model\" field", "invalid_request_error")
		return
	}

	requestedModel := model
	cm := p.loadConfigMaps()
	if plan, ok := p.routePlanFor(model, cm); ok {
		if isMultipart && !plan.fallback && len(plan.candidates) == 1 {
			model = plan.candidates[0].identifier
		} else {
			metricModel = p.handleRoutedModelRequest(w, r, model, stream, plan, cm, pri, holder, isMultipart)
			if metricModel == "" {
				// A failed route has no serving canonical model. Keep the
				// client-facing route as its request-metric label.
				metricModel = model
			}
			return
		}
	}
	canonical, merr := p.resolveRequestModelWithMaps(model, cm)
	if merr != nil {
		writeModeAccessError(w, merr)
		return
	}
	metricModel = canonical
	targetModel := canonical
	if upstream := cm.modelUpstream[canonical]; upstream != "" {
		targetModel = upstream
	}
	defaults := cm.modelDefaults[canonical]
	if isMultipart {
		if targetModel != requestedModel {
			newCleanup, rerr := RewriteMultipartModel(r, targetModel)
			if rerr != nil {
				writeJSONError(w, http.StatusBadRequest, "rewrite multipart model: "+rerr.Error(), "invalid_request_error")
				return
			}
			cleanup()
			cleanup = newCleanup
		}
	} else if targetModel != model || len(defaults) > 0 {
		rewriteModel := ""
		if targetModel != model {
			rewriteModel = targetModel
		}
		if rerr := RewriteJSONRequest(r, rewriteModel, defaults); rerr != nil {
			writeJSONError(w, http.StatusBadRequest, "rewrite JSON request: "+rerr.Error(), "invalid_request_error")
			return
		}
	}

	// Local model: acquire through the FSM/admission controller.
	if p.manager.HasModel(canonical) {
		if p.shouldCommitSSE(r, stream, canonical) {
			p.handleCommittedSSE(w, r, model, canonical, pri, holder, cm)
			return
		}
		endpoint, err := p.manager.Acquire(r.Context(), canonical, pri)
		if err != nil {
			p.writeAcquireError(w, r, canonical, err)
			return
		}
		defer func() {
			if rerr := p.manager.Release(canonical); rerr != nil {
				p.logger.Warn("release in-flight failed", "model", canonical, "error", rerr)
			}
		}()
		p.logger.Debug("forwarding model request",
			"model", canonical, "requested_model", model, "priority", pri.String(), "holder", holder,
			"endpoint", endpoint, "trace_id", obs.TraceID(r.Context()))
		wrote, perr := p.forwardOnce(w, r, endpoint, cm.modelAPIKey[canonical], true)
		if !wrote {
			p.writeProxyError(w, perr)
		}
		return
	}

	// Remote node-agent model: placement by scorer over live registry nodes.
	if p.registry != nil {
		scores := p.selectRemoteNodes(canonical)
		if len(scores) > 0 {
			nodeIDs := make([]string, 0, len(scores))
			endpoints := make([]string, 0, len(scores))
			for _, sc := range scores {
				nodeIDs = append(nodeIDs, sc.Node.NodeID)
				endpoints = append(endpoints, sc.Node.Endpoint)
			}
			p.forwardRemote(w, r, canonical, nodeIDs, endpoints)
			return
		}
	}

	writeJSONError(w, http.StatusNotFound, "model \""+model+"\" not found", "model_not_found")
}

func (p *Proxy) selectRemoteNodes(model string) []scheduler.NodeScore {
	cm := p.loadConfigMaps()
	nodes := p.registry.List()
	withModel := make([]cluster.Node, 0, len(nodes))
	for _, n := range nodes {
		if _, ok := n.Models[model]; ok && n.Endpoint != "" {
			withModel = append(withModel, n)
		}
	}
	req := scheduler.PlacementRequest{
		ModelID:            model,
		NodeSelector:       cm.modelSelector[model],
		GPU:                cm.modelGPU[model],
		VRAMRequiredMB:     cm.modelVRAM[model],
		SafetyMarginMB:     p.safetyMarginMB,
		MaxHeartbeatAge:    p.registry.TTL(),
		Now:                time.Now().UTC(),
		RequireModel:       true,
		OptimisticInFlight: p.snapshotInFlight(),
	}
	return scheduler.ScoreNodes(withModel, req)
}

func (p *Proxy) incRemote(nodeID string) {
	p.remoteMu.Lock()
	p.remoteInFlight[nodeID]++
	p.remoteMu.Unlock()
}

func (p *Proxy) decRemote(nodeID string) {
	p.remoteMu.Lock()
	if p.remoteInFlight[nodeID] > 0 {
		p.remoteInFlight[nodeID]--
	}
	p.remoteMu.Unlock()
}

func (p *Proxy) snapshotInFlight() map[string]int {
	p.remoteMu.Lock()
	defer p.remoteMu.Unlock()
	out := make(map[string]int, len(p.remoteInFlight))
	for k, v := range p.remoteInFlight {
		out[k] = v
	}
	return out
}

func (p *Proxy) forwardRemote(w http.ResponseWriter, r *http.Request, model string, nodeIDs, endpoints []string) {
	wrote, err := p.forwardRemoteAttempt(w, r, model, nodeIDs, endpoints)
	if !wrote {
		p.writeProxyError(w, err)
	}
}

// forwardRemoteAttempt retries remote endpoints without writing a terminal
// error. The caller decides whether an exhausted attempt may fall through to
// another route candidate; a started response is always final.
func (p *Proxy) forwardRemoteAttempt(w http.ResponseWriter, r *http.Request, model string, nodeIDs, endpoints []string) (bool, error) {
	maxAttempts := len(endpoints)
	if r.GetBody == nil {
		maxAttempts = 1 // multipart spooled bodies are not rewindable via GetBody
	}
	if maxAttempts > 3 {
		maxAttempts = 3 // at most 2 retries
	}
	var lastErr error
	for i := 0; i < maxAttempts; i++ {
		if i > 0 {
			body, err := r.GetBody()
			if err != nil {
				break
			}
			r.Body = body
		}
		p.incRemote(nodeIDs[i])
		wrote, perr := p.forwardOnce(w, r, endpoints[i], "", false)
		p.decRemote(nodeIDs[i])
		if wrote {
			return true, nil
		}
		lastErr = perr
	}
	return false, lastErr
}

func (p *Proxy) writeProxyError(w http.ResponseWriter, err error) {
	if err == nil {
		err = errors.New("upstream connection failed")
	}
	writeJSONError(w, http.StatusBadGateway, "upstream error: "+err.Error(), "bad_gateway")
}

func (p *Proxy) writeAcquireError(w http.ResponseWriter, r *http.Request, model string, err error) {
	p.logger.Warn("model acquire failed", "model", model, "error", err)
	info := acquireErrorInfo(r.Context(), err, model, p.maxQueueDepth)
	if errors.Is(err, manager.ErrModelNotFound) {
		info.Message = "model \"" + model + "\" not found"
	}
	writeAPIErrorDetails(w, info.Status, info.Message, info.Type, info.Code, info.RetryAfter, info.Details)
}

// capacityErrorDetails maps a scheduler.CapacityError into additive OpenAI
// error details and a blocker-naming message. modelField is "model" for
// inference or "lease_request" for lease creation.
func capacityErrorDetails(err error, modelField, modelValue string) (map[string]any, string, bool) {
	var ce *scheduler.CapacityError
	if !errors.As(err, &ce) || ce == nil {
		return nil, "", false
	}
	details := map[string]any{}
	if modelField != "" && modelValue != "" {
		details[modelField] = modelValue
	}
	gpu := strings.Join(ce.GPUs, ",")
	if gpu != "" {
		details["gpu"] = gpu
	}
	details["required_mb"] = ce.RequiredMB
	details["free_mb"] = ce.FreeMB
	if len(ce.Blockers) > 0 {
		blockers := make([]map[string]any, 0, len(ce.Blockers))
		for _, b := range ce.Blockers {
			bm := map[string]any{}
			if b.Kind != "" {
				bm["kind"] = b.Kind
			}
			if b.ID != "" {
				bm["id"] = b.ID
			}
			if b.Owner != "" {
				bm["owner"] = b.Owner
			}
			if b.VRAMMB != 0 {
				bm["vram_mb"] = b.VRAMMB
			}
			if b.State != "" {
				bm["state"] = b.State
			}
			blockers = append(blockers, bm)
		}
		details["blockers"] = blockers
	}
	return details, capacityErrorMessage(ce, gpu), true
}

func capacityErrorMessage(ce *scheduler.CapacityError, gpu string) string {
	var msg string
	if ce.Kind == "ram" {
		msg = fmt.Sprintf("host RAM: need %d MB, %d MB free", ce.RequiredMB, ce.FreeMB)
	} else {
		if gpu == "" {
			gpu = "__all__"
		}
		msg = fmt.Sprintf("GPU %s: need %d MB, %d MB free", gpu, ce.RequiredMB, ce.FreeMB)
	}
	if len(ce.Blockers) > 0 {
		msg += "; blocked by " + formatCapacityBlocker(ce.Blockers[0])
	}
	return msg
}

func formatCapacityBlocker(b scheduler.Blocker) string {
	kind := b.Kind
	if kind == "" {
		kind = "blocker"
	}
	label := kind
	if kind == "external" && (b.ID == "" || b.ID == "external") {
		label = "external usage"
	} else if b.ID != "" {
		label = kind + " " + b.ID
	}
	var attrs []string
	if b.Owner != "" {
		attrs = append(attrs, "holder "+b.Owner)
	}
	if b.State != "" && kind != "lease" {
		attrs = append(attrs, "state "+b.State)
	}
	if b.VRAMMB > 0 {
		attrs = append(attrs, fmt.Sprintf("%d MB", b.VRAMMB))
	}
	if len(attrs) > 0 {
		return label + " (" + strings.Join(attrs, ", ") + ")"
	}
	return label
}

type trackingResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
	status      int
}

func (t *trackingResponseWriter) WriteHeader(code int) {
	if !t.wroteHeader {
		t.wroteHeader = true
		t.status = code
		t.ResponseWriter.WriteHeader(code)
	}
}

func (t *trackingResponseWriter) Write(p []byte) (int, error) {
	if !t.wroteHeader {
		t.wroteHeader = true
		t.status = http.StatusOK
	}
	return t.ResponseWriter.Write(p)
}

func (t *trackingResponseWriter) Flush() {
	if f, ok := t.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (t *trackingResponseWriter) Unwrap() http.ResponseWriter { return t.ResponseWriter }

func (p *Proxy) forwardOnce(w http.ResponseWriter, r *http.Request, endpoint, backendKey string, localBackend bool) (bool, error) {
	target, err := url.Parse(endpoint)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return false, errors.New("invalid backend endpoint " + endpoint)
	}
	basePath := strings.TrimRight(target.Path, "/")
	tw := &trackingResponseWriter{ResponseWriter: w}
	var proxyErr error
	rp := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = target.Scheme
			req.URL.Host = target.Host
			if basePath != "" {
				req.URL.Path = basePath + req.URL.Path
			}
			req.Host = target.Host
			if localBackend {
				// Never leak a client/vramsched bearer token to an inference
				// engine; send the configured backend key if one exists.
				req.Header.Del("Authorization")
				if backendKey != "" {
					req.Header.Set("Authorization", "Bearer "+backendKey)
				}
			}
			// Propagate W3C trace context to the inference engine.
			obs.InjectContext(req.Context(), req.Header)
		},
		// -1 disables response buffering so SSE tokens stream immediately.
		FlushInterval: -1,
		Transport:     p.transport,
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, err error) {
			proxyErr = err
			p.logger.Warn("upstream proxy error", "endpoint", endpoint, "path", req.URL.Path, "error", err)
			// If nothing was written yet, the caller may retry another node or
			// write a JSON error. If streaming already started, leave it alone.
		},
	}
	rp.ServeHTTP(tw, r)
	if tw.wroteHeader {
		return true, nil
	}
	return false, proxyErr
}

func (p *Proxy) writeModelControlError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, manager.ErrModelNotFound):
		writeJSONError(w, http.StatusNotFound, err.Error(), "model_not_found")
	case errors.Is(err, manager.ErrInFlight), errors.Is(err, manager.ErrBusy):
		writeJSONError(w, http.StatusConflict, err.Error(), "conflict")
	case errors.Is(err, manager.ErrPinned), errors.Is(err, manager.ErrNotEvictable),
		errors.Is(err, driver.ErrUnsupportedTarget), errors.Is(err, driver.ErrInvalidTransition):
		writeJSONError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
	case errors.Is(err, context.DeadlineExceeded):
		writeAPIError(w, http.StatusGatewayTimeout, err.Error(), "timeout", "timeout", "")
	default:
		writeJSONError(w, http.StatusServiceUnavailable, err.Error(), "service_unavailable")
	}
}

func (p *Proxy) forwardAdminModelAction(w http.ResponseWriter, r *http.Request, canonical, action string, body []byte) bool {
	if p.registry == nil {
		return false
	}
	scores := p.selectRemoteNodes(canonical)
	if len(scores) == 0 {
		return false
	}
	endpoint := strings.TrimRight(scores[0].Node.Endpoint, "/") + "/api/v1/models/" + url.PathEscape(canonical) + "/" + action
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, endpoint, reader)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "build request: "+err.Error(), "bad_gateway")
		return true
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if h := p.adminAuthHeader(); h != "" {
		req.Header.Set("Authorization", h)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "forward model action: "+err.Error(), "bad_gateway")
		return true
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
	return true
}

func (p *Proxy) handleModelWake(w http.ResponseWriter, r *http.Request) {
	requested := r.PathValue("id")
	canonical, merr := p.resolveRequestModel(requested)
	if merr != nil {
		writeModeAccessError(w, merr)
		return
	}
	if p.manager.HasModel(canonical) {
		if err := p.manager.Wake(r.Context(), canonical, manager.PriorityInteractive); err != nil {
			p.writeModelControlError(w, err)
			return
		}
		snap, _ := p.manager.ModelSnapshot(canonical)
		writeJSON(w, http.StatusOK, snap)
		return
	}
	if p.forwardAdminModelAction(w, r, canonical, "wake", nil) {
		return
	}
	writeJSONError(w, http.StatusNotFound, "model \""+requested+"\" not found", "model_not_found")
}

func (p *Proxy) handleModelSleep(w http.ResponseWriter, r *http.Request) {
	requested := r.PathValue("id")
	canonical := p.canonicalModel(requested)
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	raw, _ := io.ReadAll(r.Body)
	level := 1
	if len(bytes.TrimSpace(raw)) > 0 {
		var payload struct {
			Level int `json:"level"`
		}
		if err := decodeStrictJSON(bytes.NewReader(raw), &payload, true); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid sleep request: "+err.Error(), "invalid_request_error")
			return
		}
		if payload.Level != 0 {
			level = payload.Level
		}
	}
	if level != 1 && level != 2 {
		writeJSONError(w, http.StatusBadRequest, "sleep level must be 1 or 2", "invalid_request_error")
		return
	}
	if p.manager.HasModel(canonical) {
		target := driver.StateSleepingL1
		if level == 2 {
			target = driver.StateSleepingL2
		}
		if err := p.manager.Evict(r.Context(), canonical, target); err != nil {
			p.writeModelControlError(w, err)
			return
		}
		snap, _ := p.manager.ModelSnapshot(canonical)
		writeJSON(w, http.StatusOK, snap)
		return
	}
	if p.forwardAdminModelAction(w, r, canonical, "sleep", raw) {
		return
	}
	writeJSONError(w, http.StatusNotFound, "model \""+requested+"\" not found", "model_not_found")
}

func (p *Proxy) handleModelUnload(w http.ResponseWriter, r *http.Request) {
	requested := r.PathValue("id")
	canonical := p.canonicalModel(requested)
	if p.manager.HasModel(canonical) {
		if err := p.manager.Evict(r.Context(), canonical, driver.StateUnloaded); err != nil {
			p.writeModelControlError(w, err)
			return
		}
		snap, _ := p.manager.ModelSnapshot(canonical)
		writeJSON(w, http.StatusOK, snap)
		return
	}
	if p.forwardAdminModelAction(w, r, canonical, "unload", nil) {
		return
	}
	writeJSONError(w, http.StatusNotFound, "model \""+requested+"\" not found", "model_not_found")
}

// Ensure json package stays used for admin payload decoding helpers.
