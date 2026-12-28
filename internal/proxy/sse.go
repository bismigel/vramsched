package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/obs"
	"github.com/bismigel/vramsched/internal/scheduler"
)

const (
	sseWakeComment = ": waking model...\n\n"
	sseDoneFrame   = "data: [DONE]\n\n"
	sseCopyBufSize = 32 << 10
)

type acquireErrInfo struct {
	Status     int
	Message    string
	Type       string
	Code       string
	RetryAfter string
	Details    map[string]any
}

// acquireErrorInfo maps a manager.Acquire error to the OpenAI error fields.
// The ctx parameter is the request context; its cancellation/timeout checks
// come after the concrete model errors to preserve the existing mapping order.
func acquireErrorInfo(ctx context.Context, err error, model string, maxQueueDepth int) acquireErrInfo {
	switch {
	case errors.Is(err, manager.ErrModelNotFound):
		return acquireErrInfo{
			Status:  http.StatusNotFound,
			Message: "model not found",
			Type:    "model_not_found",
			Code:    "model_not_found",
		}
	case errors.Is(err, manager.ErrQueueFull):
		details := map[string]any{"max_queue_depth": maxQueueDepth}
		if model != "" {
			details["model"] = model
		}
		return acquireErrInfo{
			Status:     http.StatusTooManyRequests,
			Message:    "model queue is full: " + err.Error(),
			Type:       "rate_limit_error",
			Code:       "rate_limit_exceeded",
			RetryAfter: "5",
			Details:    details,
		}
	case errors.Is(err, scheduler.ErrInsufficientVRAM), errors.Is(err, scheduler.ErrInsufficientRAM):
		details, msg, ok := capacityErrorDetails(err, "model", model)
		if !ok {
			msg = "model unavailable: " + err.Error()
		}
		return acquireErrInfo{
			Status:  http.StatusServiceUnavailable,
			Message: msg,
			Type:    "service_unavailable",
			Code:    "insufficient_capacity",
			Details: details,
		}
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return acquireErrInfo{
			Status:  http.StatusGatewayTimeout,
			Message: "model wake timed out: " + err.Error(),
			Type:    "timeout",
			Code:    "timeout",
		}
	case errors.Is(ctx.Err(), context.Canceled):
		return acquireErrInfo{
			Status:  http.StatusServiceUnavailable,
			Message: "request cancelled",
			Type:    "cancelled",
			Code:    "cancelled",
		}
	case errors.Is(err, context.DeadlineExceeded):
		return acquireErrInfo{
			Status:  http.StatusGatewayTimeout,
			Message: "model wake timed out: " + err.Error(),
			Type:    "timeout",
			Code:    "timeout",
		}
	default:
		return acquireErrInfo{
			Status:  http.StatusServiceUnavailable,
			Message: "model unavailable: " + err.Error(),
			Type:    "service_unavailable",
			Code:    "service_unavailable",
		}
	}
}

func sseAcquireErrorInfo(ctx context.Context, err error, model string, maxQueueDepth int) acquireErrInfo {
	info := acquireErrorInfo(ctx, err, model, maxQueueDepth)
	if errors.Is(err, manager.ErrQueueFull) {
		if info.Details == nil {
			info.Details = map[string]any{}
		}
		info.Details["retry_after_seconds"] = 5
	}
	return info
}

func flushResponseWriter(w http.ResponseWriter) {
	for {
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
			return
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		w = u.Unwrap()
	}
}

func isSSECommitRoute(path string) bool {
	switch path {
	case "/v1/chat/completions", "/v1/completions", "/v1/responses":
		return true
	default:
		return false
	}
}

func (p *Proxy) shouldCommitSSE(r *http.Request, stream bool, canonical string) bool {
	if !stream || p.sseKeepaliveInterval <= 0 {
		return false
	}
	if !isSSECommitRoute(r.URL.Path) {
		return false
	}
	if !p.manager.HasModel(canonical) {
		return false
	}
	snap, ok := p.manager.ModelSnapshot(canonical)
	if !ok {
		return false
	}
	// Commit early unless the model is immediately grantable: Active with no
	// transition in progress. When Active but a transition is running (e.g.
	// an eviction), Acquire queues behind it and keepalives must flow.
	if snap.State == driver.StateActive && snap.Transition == "" {
		return false
	}
	return true
}

// writeSSEError emits a post-commit error frame followed by the terminal
// [DONE] frame. Existing HTTP status/headers can no longer be changed.
func (p *Proxy) writeSSEError(w http.ResponseWriter, info acquireErrInfo) {
	code := info.Code
	if code == "" {
		code = info.Type
	}
	errObj := map[string]any{
		"message": info.Message,
		"type":    info.Type,
		"code":    code,
		"param":   nil,
	}
	if len(info.Details) > 0 {
		errObj["details"] = info.Details
	}
	payload, err := json.Marshal(map[string]any{"error": errObj})
	if err != nil {
		payload = []byte(`{"error":{"message":"internal error","type":"server_error","code":"server_error","param":null}}`)
	}
	// D30: emit "event: error" before the data payload so SSE clients can
	// distinguish error frames from normal chunk data.
	frame := append([]byte("event: error\n"), []byte("data: ")...)
	frame = append(frame, payload...)
	frame = append(frame, '\n', '\n')
	frame = append(frame, sseDoneFrame...)
	if _, werr := w.Write(frame); werr == nil {
		flushResponseWriter(w)
	}
}

// handleCommittedSSE commits 200 text/event-stream, streams keepalive comment
// frames while Acquire runs, and then either streams the upstream response or
// emits a terminal SSE error frame.
func (p *Proxy) handleCommittedSSE(w http.ResponseWriter, r *http.Request, requested, canonical string, pri manager.Priority, holder string, cm *configMaps) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	h.Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, sseWakeComment); err != nil {
		return
	}
	flushResponseWriter(w)

	ctx, cancel := context.WithCancel(r.Context())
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

	ticker := time.NewTicker(p.sseKeepaliveInterval)
	defer ticker.Stop()

	var res acquireResult
	aborted := false
	for !aborted {
		select {
		case res = <-resultCh:
			aborted = true // loop exit; distinguished below by res.err
		case <-r.Context().Done():
			cancel()
			late := <-resultCh
			if late.err == nil {
				if rerr := p.manager.Release(canonical); rerr != nil {
					p.logger.Warn("release in-flight failed", "model", canonical, "error", rerr)
				}
			}
			return
		case <-ticker.C:
			if _, err := io.WriteString(w, sseWakeComment); err != nil {
				cancel()
				late := <-resultCh
				if late.err == nil {
					if rerr := p.manager.Release(canonical); rerr != nil {
						p.logger.Warn("release in-flight failed", "model", canonical, "error", rerr)
					}
				}
				return
			}
			flushResponseWriter(w)
		}
	}

	if res.err != nil {
		p.logger.Warn("model acquire failed", "model", canonical, "error", res.err)
		info := sseAcquireErrorInfo(r.Context(), res.err, canonical, p.maxQueueDepth)
		if errors.Is(res.err, manager.ErrModelNotFound) {
			info.Message = "model \"" + canonical + "\" not found"
		}
		p.writeSSEError(w, info)
		return
	}
	defer func() {
		if rerr := p.manager.Release(canonical); rerr != nil {
			p.logger.Warn("release in-flight failed", "model", canonical, "error", rerr)
		}
	}()

	p.logger.Debug("forwarding model request",
		"model", canonical, "requested_model", requested, "priority", pri.String(), "holder", holder,
		"endpoint", res.endpoint, "trace_id", obs.TraceID(r.Context()))

	req, err := p.buildSSEUpstreamRequest(r, res.endpoint, cm.modelAPIKey[canonical])
	if err != nil {
		p.logger.Warn("upstream sse request error", "endpoint", res.endpoint, "error", err)
		p.writeSSEError(w, acquireErrInfo{
			Status:  http.StatusBadGateway,
			Message: "upstream error: " + err.Error(),
			Type:    "upstream_error",
			Code:    "bad_gateway",
		})
		return
	}
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		p.logger.Warn("upstream sse error", "endpoint", res.endpoint, "path", req.URL.Path, "error", err)
		p.writeSSEError(w, acquireErrInfo{
			Status:  http.StatusBadGateway,
			Message: "upstream error: " + err.Error(),
			Type:    "upstream_error",
			Code:    "bad_gateway",
		})
		return
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		p.logger.Warn("upstream sse non-200", "endpoint", res.endpoint, "status", resp.StatusCode)
		p.writeSSEError(w, upstreamSSEErrorInfo(resp.StatusCode, body))
		return
	}
	defer resp.Body.Close()

	buf := make([]byte, sseCopyBufSize)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			flushResponseWriter(w)
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) {
				p.logger.Debug("upstream sse read ended", "endpoint", res.endpoint, "error", rerr)
			}
			return
		}
	}
}

func (p *Proxy) buildSSEUpstreamRequest(r *http.Request, endpoint, backendKey string) (*http.Request, error) {
	target, err := url.Parse(endpoint)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return nil, fmt.Errorf("invalid backend endpoint %s", endpoint)
	}
	req := r.Clone(r.Context())
	basePath := strings.TrimRight(target.Path, "/")
	req.URL.Scheme = target.Scheme
	req.URL.Host = target.Host
	if basePath != "" {
		req.URL.Path = basePath + r.URL.Path
	}
	req.Host = target.Host
	req.RequestURI = ""
	req.Header.Del("Authorization")
	if backendKey != "" {
		req.Header.Set("Authorization", "Bearer "+backendKey)
	}
	obs.InjectContext(req.Context(), req.Header)
	return req, nil
}

func upstreamSSEErrorInfo(status int, body []byte) acquireErrInfo {
	info := acquireErrInfo{
		Status:  status,
		Message: fmt.Sprintf("upstream error: HTTP %d", status),
		Type:    "upstream_error",
		Code:    "bad_gateway",
	}
	var payload struct {
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &payload) == nil && payload.Error != nil {
		if payload.Error.Message != "" {
			info.Message = payload.Error.Message
		}
		if payload.Error.Type != "" {
			info.Type = payload.Error.Type
		}
		if payload.Error.Code != "" {
			info.Code = payload.Error.Code
		}
	}
	return info
}
