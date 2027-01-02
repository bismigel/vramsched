package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/bismigel/vramsched/internal/manager"
)

var (
	errRouteCandidateAlreadyTried = errors.New("route candidate already tried")
	errRoutedSSEAttemptAborted    = errors.New("routed SSE attempt aborted")
	errRoutedSSERemoteCandidate   = errors.New("remote candidate cannot be used after SSE commit")
)

func resetJSONBody(r *http.Request, data []byte) {
	r.Body = io.NopCloser(bytes.NewReader(data))
	r.ContentLength = int64(len(data))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}
}

func readOriginalJSONBody(r *http.Request) ([]byte, error) {
	var (
		data []byte
		err  error
	)
	if r.GetBody != nil {
		var body io.ReadCloser
		body, err = r.GetBody()
		if err == nil {
			data, err = io.ReadAll(body)
			_ = body.Close()
		}
	} else {
		data, err = io.ReadAll(r.Body)
		_ = r.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	resetJSONBody(r, data)
	return data, nil
}

func recordRouteFailure(failures *[]routeAttemptFailure, failed map[string]bool, candidate routeCandidate, canonical string, err error, modeErr *modeAccessError) {
	recordRouteFailureWithKind(failures, failed, candidate, canonical, err, modeErr, routeFailureAcquire)
}

func recordRouteFailureWithKind(failures *[]routeAttemptFailure, failed map[string]bool, candidate routeCandidate, canonical string, err error, modeErr *modeAccessError, kind routeFailureKind) {
	*failures = append(*failures, routeAttemptFailure{candidate: candidate.identifier, canonical: canonical, err: err, modeErr: modeErr, kind: kind})
	if canonical != "" {
		failed[canonical] = true
	}
}

// prepareRouteAttempt rewinds the original JSON body, resolves one candidate,
// and applies that candidate's upstream model and default parameters.
func (p *Proxy) prepareRouteAttempt(r *http.Request, original []byte, candidate routeCandidate, cm *configMaps, failed map[string]bool) (string, *routeAttemptFailure, error) {
	resetJSONBody(r, original)
	canonical, modeErr, err := p.resolveRouteCandidate(candidate, cm)
	if canonical != "" && failed[canonical] {
		return "", nil, errRouteCandidateAlreadyTried
	}
	if modeErr != nil {
		return canonical, &routeAttemptFailure{candidate: candidate.identifier, canonical: canonical, modeErr: modeErr}, nil
	}
	if err != nil {
		return canonical, &routeAttemptFailure{candidate: candidate.identifier, canonical: canonical, err: err}, nil
	}
	targetModel := canonical
	if upstream := cm.modelUpstream[canonical]; upstream != "" {
		targetModel = upstream
	}
	if err := RewriteJSONRequest(r, targetModel, cm.modelDefaults[canonical]); err != nil {
		return "", nil, err
	}
	return canonical, nil, nil
}

func routeAttemptDetails(failures []routeAttemptFailure) []map[string]any {
	out := make([]map[string]any, 0, len(failures))
	for _, failure := range failures {
		item := map[string]any{"candidate": failure.candidate}
		if failure.canonical != "" {
			item["model"] = failure.canonical
		}
		if failure.modeErr != nil {
			item["code"] = failure.modeErr.code
			item["error"] = failure.modeErr.message
			if len(failure.modeErr.details) > 0 {
				item["details"] = failure.modeErr.details
			}
		} else if failure.err != nil {
			item["error"] = failure.err.Error()
			if details, _, ok := capacityErrorDetails(failure.err, "model", failure.canonical); ok {
				item["details"] = details
			}
		}
		out = append(out, item)
	}
	return out
}

func routeExhaustionInfo(plan routePlan, failures []routeAttemptFailure) acquireErrInfo {
	return acquireErrInfo{
		Status:  http.StatusServiceUnavailable,
		Message: fmt.Sprintf("no available candidate for route %q", plan.name),
		Type:    "service_unavailable",
		Code:    "no_available_route",
		Details: map[string]any{"route": plan.name, "attempts": routeAttemptDetails(failures)},
	}
}

func (p *Proxy) writeRouteFailures(w http.ResponseWriter, r *http.Request, plan routePlan, failures []routeAttemptFailure) {
	if !plan.fallback && len(failures) > 0 {
		last := failures[len(failures)-1]
		if last.modeErr != nil {
			writeModeAccessError(w, last.modeErr)
			return
		}
		if last.err != nil {
			if last.kind == routeFailureUpstream {
				p.writeProxyError(w, last.err)
			} else {
				p.writeAcquireError(w, r, last.canonical, last.err)
			}
			return
		}
	}
	info := routeExhaustionInfo(plan, failures)
	writeAPIErrorDetails(w, info.Status, info.Message, info.Type, info.Code, info.RetryAfter, info.Details)
}

func (p *Proxy) routeCandidatesLocal(candidates []routeCandidate, cm *configMaps) bool {
	for _, candidate := range candidates {
		canonical, modeErr, err := p.resolveRouteCandidate(candidate, cm)
		if modeErr != nil || err != nil || canonical == "" || p.manager == nil || !p.manager.HasModel(canonical) {
			return false
		}
	}
	return true
}

// handleRoutedModelRequest handles only configured routes. The ordinary
// alias/mode/direct-model path remains in handleModelRequest unchanged.
func (p *Proxy) handleRoutedModelRequest(w http.ResponseWriter, r *http.Request, requested string, stream bool, plan routePlan, cm *configMaps, pri manager.Priority, holder string, isMultipart bool) string {
	if isMultipart {
		writeAPIErrorDetails(w, http.StatusServiceUnavailable, "auto and fallback routes require a JSON inference body", "service_unavailable", "route_multipart_unsupported", "", map[string]any{"route": plan.name})
		return ""
	}
	original, err := readOriginalJSONBody(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "read JSON request body: "+err.Error(), "invalid_request_error")
		return ""
	}
	failures := make([]routeAttemptFailure, 0, len(plan.candidates))
	failed := make(map[string]bool)
	for i, candidate := range plan.candidates {
		if err := r.Context().Err(); err != nil {
			p.writeAcquireError(w, r, "", err)
			return ""
		}
		canonical, failure, err := p.prepareRouteAttempt(r, original, candidate, cm, failed)
		if errors.Is(err, errRouteCandidateAlreadyTried) {
			continue
		}
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "rewrite routed request: "+err.Error(), "invalid_request_error")
			return ""
		}
		if failure != nil {
			recordRouteFailure(&failures, failed, candidate, failure.canonical, failure.err, failure.modeErr)
			continue
		}

		if p.manager.HasModel(canonical) {
			if stream && p.shouldCommitSSE(r, stream, canonical) && p.routeCandidatesLocal(plan.candidates[i:], cm) {
				return p.handleRoutedSSE(w, r, plan, cm, pri, holder, original, i, failures, failed)
			}
			endpoint, acquireErr := p.manager.Acquire(r.Context(), canonical, pri)
			if acquireErr != nil {
				recordRouteFailure(&failures, failed, candidate, canonical, acquireErr, nil)
				if r.Context().Err() != nil {
					p.writeAcquireError(w, r, canonical, acquireErr)
					return ""
				}
				continue
			}
			wrote, forwardErr := p.forwardOnce(w, r, endpoint, cm.modelAPIKey[canonical], true)
			if releaseErr := p.manager.Release(canonical); releaseErr != nil {
				p.logger.Warn("release in-flight failed", "model", canonical, "error", releaseErr)
			}
			if wrote {
				return canonical
			}
			if forwardErr == nil {
				forwardErr = errors.New("upstream connection failed")
			}
			recordRouteFailureWithKind(&failures, failed, candidate, canonical, forwardErr, nil, routeFailureUpstream)
			continue
		}

		if p.registry != nil {
			scores := p.selectRemoteNodes(canonical)
			if len(scores) > 0 {
				nodeIDs := make([]string, 0, len(scores))
				endpoints := make([]string, 0, len(scores))
				for _, score := range scores {
					nodeIDs = append(nodeIDs, score.Node.NodeID)
					endpoints = append(endpoints, score.Node.Endpoint)
				}
				wrote, remoteErr := p.forwardRemoteAttempt(w, r, canonical, nodeIDs, endpoints)
				if wrote {
					return canonical
				}
				if remoteErr == nil {
					remoteErr = errors.New("upstream connection failed")
				}
				recordRouteFailureWithKind(&failures, failed, candidate, canonical, remoteErr, nil, routeFailureUpstream)
				continue
			}
		}
		recordRouteFailure(&failures, failed, candidate, canonical, manager.ErrModelNotFound, nil)
	}
	p.writeRouteFailures(w, r, plan, failures)
	return ""
}

// acquireRoutedSSE waits for one local candidate while emitting the same
// keepalive comments as the existing committed-SSE path.
func (p *Proxy) acquireRoutedSSE(ctx context.Context, w http.ResponseWriter, r *http.Request, canonical string, pri manager.Priority, ticker *time.Ticker) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type acquireResult struct {
		endpoint string
		err      error
	}
	resultCh := make(chan acquireResult, 1)
	go func() {
		endpoint, err := p.manager.Acquire(ctx, canonical, pri)
		resultCh <- acquireResult{endpoint: endpoint, err: err}
	}()
	for {
		select {
		case result := <-resultCh:
			return result.endpoint, result.err
		case <-r.Context().Done():
			cancel()
			late := <-resultCh
			if late.err == nil {
				_ = p.manager.Release(canonical)
			}
			return "", errRoutedSSEAttemptAborted
		case <-ticker.C:
			if _, err := io.WriteString(w, sseWakeComment); err != nil {
				cancel()
				late := <-resultCh
				if late.err == nil {
					_ = p.manager.Release(canonical)
				}
				return "", errRoutedSSEAttemptAborted
			}
			flushResponseWriter(w)
		}
	}
}

// forwardRoutedSSE owns one successful acquisition until this function returns.
// The boolean result reports whether the caller may try another candidate.
func (p *Proxy) forwardRoutedSSE(w http.ResponseWriter, r *http.Request, candidate routeCandidate, canonical, endpoint string, cm *configMaps, failures *[]routeAttemptFailure, failed map[string]bool) (string, bool) {
	defer func() {
		if releaseErr := p.manager.Release(canonical); releaseErr != nil {
			p.logger.Warn("release in-flight failed", "model", canonical, "error", releaseErr)
		}
	}()

	if r.Context().Err() != nil {
		return "", false
	}
	req, buildErr := p.buildSSEUpstreamRequest(r, endpoint, cm.modelAPIKey[canonical])
	if buildErr != nil {
		recordRouteFailureWithKind(failures, failed, candidate, canonical, buildErr, nil, routeFailureUpstream)
		return "", r.Context().Err() == nil
	}
	resp, roundTripErr := p.transport.RoundTrip(req)
	if roundTripErr != nil {
		recordRouteFailureWithKind(failures, failed, candidate, canonical, roundTripErr, nil, routeFailureUpstream)
		return "", r.Context().Err() == nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		p.writeSSEError(w, upstreamSSEErrorInfo(resp.StatusCode, body))
		return canonical, false
	}

	defer resp.Body.Close()
	buf := make([]byte, sseCopyBufSize)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return canonical, false
			}
			flushResponseWriter(w)
		}
		if readErr != nil {
			return canonical, false
		}
	}
}

// handleRoutedSSE commits once, then tries local candidates in order. An
// upstream response is never replayed: once an upstream status arrives, its
// result is returned using the existing SSE error/stream behavior.
func (p *Proxy) handleRoutedSSE(w http.ResponseWriter, r *http.Request, plan routePlan, cm *configMaps, pri manager.Priority, holder string, original []byte, start int, failures []routeAttemptFailure, failed map[string]bool) string {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	h.Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, sseWakeComment); err != nil {
		return ""
	}
	flushResponseWriter(w)
	ticker := time.NewTicker(p.sseKeepaliveInterval)
	defer ticker.Stop()

	for i := start; i < len(plan.candidates); i++ {
		candidate := plan.candidates[i]
		canonical, failure, err := p.prepareRouteAttempt(r, original, candidate, cm, failed)
		if errors.Is(err, errRouteCandidateAlreadyTried) {
			continue
		}
		if err != nil {
			p.writeSSEError(w, acquireErrInfo{Status: http.StatusBadRequest, Message: err.Error(), Type: "invalid_request_error", Code: "invalid_request_error"})
			return ""
		}
		if failure != nil {
			recordRouteFailure(&failures, failed, candidate, failure.canonical, failure.err, failure.modeErr)
			continue
		}
		if p.manager == nil || !p.manager.HasModel(canonical) {
			recordRouteFailure(&failures, failed, candidate, canonical, errRoutedSSERemoteCandidate, nil)
			continue
		}
		endpoint, acquireErr := p.acquireRoutedSSE(r.Context(), w, r, canonical, pri, ticker)
		if errors.Is(acquireErr, errRoutedSSEAttemptAborted) {
			return ""
		}
		if acquireErr != nil {
			if r.Context().Err() != nil {
				return ""
			}
			recordRouteFailure(&failures, failed, candidate, canonical, acquireErr, nil)
			continue
		}

		metricModel, retry := p.forwardRoutedSSE(w, r, candidate, canonical, endpoint, cm, &failures, failed)
		if retry {
			continue
		}
		return metricModel
	}

	if !plan.fallback && len(failures) > 0 {
		last := failures[len(failures)-1]
		if last.modeErr != nil {
			p.writeSSEError(w, acquireErrInfo{Status: last.modeErr.status, Message: last.modeErr.message, Type: last.modeErr.errType, Code: last.modeErr.code, RetryAfter: last.modeErr.retryAfter, Details: last.modeErr.details})
			return ""
		}
		if last.err != nil {
			var info acquireErrInfo
			if last.kind == routeFailureUpstream {
				info = upstreamTransportErrorInfo(last.err)
			} else {
				info = sseAcquireErrorInfo(r.Context(), last.err, last.canonical, p.maxQueueDepth)
			}
			p.writeSSEError(w, info)
			return ""
		}
	}
	p.writeSSEError(w, routeExhaustionInfo(plan, failures))
	return ""
}
