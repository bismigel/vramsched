package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/bismigel/vramsched/internal/cluster"
	"github.com/bismigel/vramsched/internal/lease"
	"github.com/bismigel/vramsched/internal/scheduler"
)

type remoteLeaseRef struct {
	NodeID   string
	Endpoint string
}

func (p *Proxy) registerLeaseRoutes(mux *http.ServeMux) {
	admin := p.requireAdminAuth
	mux.Handle("POST /v1/leases", admin(http.HandlerFunc(p.handleLeaseCreate)))
	mux.Handle("GET /v1/leases", admin(http.HandlerFunc(p.handleLeaseList)))
	mux.Handle("GET /v1/leases/{id}", admin(http.HandlerFunc(p.handleLeaseGet)))
	mux.Handle("POST /v1/leases/{id}/renew", admin(http.HandlerFunc(p.handleLeaseRenew)))
	mux.Handle("DELETE /v1/leases/{id}", admin(http.HandlerFunc(p.handleLeaseDelete)))
}

func (p *Proxy) shouldForwardLease() bool {
	return p.registry != nil && (p.centralOnly || p.leases == nil)
}

func (p *Proxy) handleLeaseCreate(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "read lease request: "+err.Error(), "invalid_request_error")
		return
	}
	var req lease.Request
	if err := decodeStrictJSON(bytes.NewReader(raw), &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid lease request: "+err.Error(), "invalid_request_error")
		return
	}
	if p.shouldForwardLease() {
		p.forwardLeaseCreate(w, r, req, raw)
		return
	}
	if p.leases == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "lease manager not configured", "server_error")
		return
	}
	created, err := p.leases.Create(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, lease.ErrInvalidRequest):
			writeJSONError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
		case errors.Is(r.Context().Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
			writeJSONError(w, http.StatusGatewayTimeout, "lease admission timed out: "+err.Error(), "timeout")
		case errors.Is(r.Context().Err(), context.Canceled):
			writeJSONError(w, http.StatusServiceUnavailable, "lease request cancelled", "cancelled")
		default:
			holder := strings.TrimSpace(req.Holder)
			if holder == "" {
				holder = "anonymous"
			}
			if details, msg, ok := capacityErrorDetails(err, "lease_request", holder); ok {
				writeAPIErrorDetails(w, http.StatusServiceUnavailable, msg, "service_unavailable", "insufficient_capacity", "", details)
				return
			}
			writeJSONError(w, http.StatusServiceUnavailable, "lease admission failed: "+err.Error(), "service_unavailable")
		}
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (p *Proxy) forwardLeaseCreate(w http.ResponseWriter, r *http.Request, req lease.Request, raw []byte) {
	score, ok := scheduler.SelectNode(p.registry.List(), scheduler.PlacementRequest{
		NodeSelector:       req.NodeSelector,
		GPU:                req.GPU,
		VRAMRequiredMB:     req.VRAMMB,
		SafetyMarginMB:     p.safetyMarginMB,
		RequireModel:       false,
		MaxHeartbeatAge:    p.registry.TTL(),
		Now:                time.Now().UTC(),
		OptimisticInFlight: p.snapshotInFlight(),
	})
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "no eligible node has capacity for this lease", "service_unavailable", "insufficient_capacity", "")
		return
	}
	endpoint := strings.TrimRight(score.Node.Endpoint, "/") + "/v1/leases"
	httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "build lease request: "+err.Error(), "bad_gateway")
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if h := p.adminAuthHeader(); h != "" {
		httpReq.Header.Set("Authorization", h)
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "forward lease to node "+score.Node.NodeID+": "+err.Error(), "bad_gateway")
		return
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
		return
	}
	var created lease.Lease
	if err := json.Unmarshal(body, &created); err != nil {
		writeJSONError(w, http.StatusBadGateway, "decode node lease response: "+err.Error(), "bad_gateway")
		return
	}
	p.remoteLeaseMu.Lock()
	p.remoteLeases[created.ID] = remoteLeaseRef{NodeID: score.Node.NodeID, Endpoint: score.Node.Endpoint}
	p.remoteLeaseMu.Unlock()
	writeJSON(w, http.StatusCreated, created)
}

func (p *Proxy) lookupRemoteLease(id string) (remoteLeaseRef, bool) {
	p.remoteLeaseMu.RLock()
	ref, ok := p.remoteLeases[id]
	p.remoteLeaseMu.RUnlock()
	return ref, ok
}

func (p *Proxy) forgetRemoteLease(id string) {
	p.remoteLeaseMu.Lock()
	delete(p.remoteLeases, id)
	p.remoteLeaseMu.Unlock()
}

func (p *Proxy) forwardLeaseRequest(w http.ResponseWriter, r *http.Request, ref remoteLeaseRef, body []byte) int {
	target := strings.TrimRight(ref.Endpoint, "/") + r.URL.Path
	httpReq, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "build request: "+err.Error(), "bad_gateway")
		return http.StatusBadGateway
	}
	if len(body) > 0 {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	if h := p.adminAuthHeader(); h != "" {
		httpReq.Header.Set("Authorization", h)
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "forward lease request to node "+ref.NodeID+": "+err.Error(), "bad_gateway")
		return http.StatusBadGateway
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
	return resp.StatusCode
}

func (p *Proxy) handleLeaseList(w http.ResponseWriter, r *http.Request) {
	seen := map[string]bool{}
	var merged []lease.Lease
	if p.leases != nil {
		for _, l := range p.leases.List() {
			if !seen[l.ID] {
				seen[l.ID] = true
				merged = append(merged, l)
			}
		}
	}
	// Query unique remote endpoints for their active leases.
	p.remoteLeaseMu.RLock()
	endpoints := map[string]bool{}
	for _, ref := range p.remoteLeases {
		endpoints[ref.Endpoint] = true
	}
	p.remoteLeaseMu.RUnlock()
	for endpoint := range endpoints {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+"/v1/leases", nil)
		if err == nil {
			if h := p.adminAuthHeader(); h != "" {
				req.Header.Set("Authorization", h)
			}
			if resp, err := p.client.Do(req); err == nil {
				var payload struct {
					Data []lease.Lease `json:"data"`
				}
				_ = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&payload)
				resp.Body.Close()
				for _, l := range payload.Data {
					if !seen[l.ID] {
						seen[l.ID] = true
						merged = append(merged, l)
					}
				}
			}
		}
		cancel()
	}
	var reserved int64
	for _, l := range merged {
		reserved += l.VRAMMB
	}
	if merged == nil {
		merged = []lease.Lease{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object":           "list",
		"data":             merged,
		"reserved_vram_mb": reserved,
	})
}

func (p *Proxy) handleLeaseGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if ref, ok := p.lookupRemoteLease(id); ok {
		status := p.forwardLeaseRequest(w, r, ref, nil)
		if status == http.StatusNotFound {
			p.forgetRemoteLease(id)
		}
		return
	}
	if p.leases == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "lease manager not configured", "server_error")
		return
	}
	l, ok := p.leases.Get(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "lease not found", "not_found")
		return
	}
	writeJSON(w, http.StatusOK, l)
}

type renewRequest struct {
	TTL lease.Duration `json:"ttl,omitempty"`
}

func (p *Proxy) handleLeaseRenew(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "read renew request: "+err.Error(), "invalid_request_error")
		return
	}
	if ref, ok := p.lookupRemoteLease(id); ok {
		status := p.forwardLeaseRequest(w, r, ref, raw)
		if status == http.StatusNotFound {
			p.forgetRemoteLease(id)
		}
		return
	}
	if p.leases == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "lease manager not configured", "server_error")
		return
	}
	var req renewRequest
	if err := decodeStrictJSON(bytes.NewReader(raw), &req, true); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid renew request: "+err.Error(), "invalid_request_error")
		return
	}
	l, err := p.leases.Renew(id, req.TTL.Duration())
	if err != nil {
		switch {
		case errors.Is(err, lease.ErrNotFound):
			writeJSONError(w, http.StatusNotFound, "lease not found", "not_found")
		case errors.Is(err, lease.ErrInvalidRequest):
			writeJSONError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
		default:
			writeJSONError(w, http.StatusInternalServerError, err.Error(), "server_error")
		}
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func (p *Proxy) handleLeaseDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if ref, ok := p.lookupRemoteLease(id); ok {
		status := p.forwardLeaseRequest(w, r, ref, nil)
		if status == http.StatusOK || status == http.StatusNotFound {
			p.forgetRemoteLease(id)
		}
		return
	}
	if p.leases == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "lease manager not configured", "server_error")
		return
	}
	l, err := p.leases.Delete(id)
	if err != nil {
		if errors.Is(err, lease.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "lease not found", "not_found")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error(), "server_error")
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func decodeStrictJSON(body io.Reader, out any, allowEmpty bool) error {
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		if allowEmpty && errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON")
		}
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, message, typ string) {
	writeAPIError(w, status, message, typ, "", "")
}

func writeAPIError(w http.ResponseWriter, status int, message, typ, code, retryAfter string) {
	writeAPIErrorDetails(w, status, message, typ, code, retryAfter, nil)
}

func writeAPIErrorDetails(w http.ResponseWriter, status int, message, typ, code, retryAfter string, details map[string]any) {
	if code == "" {
		code = typ
	}
	if retryAfter != "" {
		w.Header().Set("Retry-After", retryAfter)
	}
	errObj := map[string]any{
		"message": message,
		"type":    typ,
		"code":    code,
		"param":   nil,
	}
	if len(details) > 0 {
		errObj["details"] = details
	}
	writeJSON(w, status, map[string]any{"error": errObj})
}

func (p *Proxy) registerClusterRoutes(mux *http.ServeMux) {
	clusterMW := p.requireClusterAuth
	mux.Handle("POST /api/v1/nodes/heartbeat", clusterMW(http.HandlerFunc(p.handleNodeHeartbeat)))
	mux.Handle("GET /api/v1/nodes", clusterMW(http.HandlerFunc(p.handleNodeList)))
	mux.Handle("GET /api/v1/nodes/{id}", clusterMW(http.HandlerFunc(p.handleNodeGet)))
}

func (p *Proxy) handleNodeHeartbeat(w http.ResponseWriter, r *http.Request) {
	if p.registry == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "cluster registry not configured", "server_error")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var node cluster.Node
	if err := decodeStrictJSON(r.Body, &node, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid heartbeat: "+err.Error(), "invalid_request_error")
		return
	}
	if err := p.registry.Heartbeat(node); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
		return
	}
	stored, _ := p.registry.Get(node.NodeID)
	writeJSON(w, http.StatusOK, stored)
}

func (p *Proxy) handleNodeList(w http.ResponseWriter, _ *http.Request) {
	if p.registry == nil {
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": []cluster.Node{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": p.registry.List()})
}

func (p *Proxy) handleNodeGet(w http.ResponseWriter, r *http.Request) {
	if p.registry == nil {
		writeJSONError(w, http.StatusNotFound, "node not found", "not_found")
		return
	}
	node, ok := p.registry.Get(r.PathValue("id"))
	if !ok {
		writeJSONError(w, http.StatusNotFound, "node not found", "not_found")
		return
	}
	writeJSON(w, http.StatusOK, node)
}
