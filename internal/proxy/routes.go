package proxy

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/driver"
)

// RouteConfig is the strict config representation of a client-facing route.
type RouteConfig = config.RouteConfig

type routeCandidate struct {
	identifier   string
	wakeOnDemand bool
}

type routePlan struct {
	name       string
	candidates []routeCandidate
	fallback   bool
}

func routeObject(name string, rc RouteConfig) map[string]any {
	obj := map[string]any{
		"id":       name,
		"object":   "model",
		"created":  0,
		"owned_by": "vramsched",
		"route":    true,
	}
	if rc.Auto() {
		obj["candidates"] = append([]string(nil), rc.Candidates...)
		obj["policy"] = "first-available"
		obj["wake_on_demand"] = rc.WakeOnDemandEnabled()
	} else {
		obj["target"] = rc.Target
		if rc.FallbackAuto() {
			obj["fallback"] = "auto"
		}
	}
	return obj
}

func routePublicObject(requested string, cm *configMaps) (map[string]any, bool) {
	if cm == nil {
		return nil, false
	}
	rc, ok := cm.routes[requested]
	if !ok {
		return nil, false
	}
	return routeObject(requested, rc), true
}

func cloneRoutes(in map[string]RouteConfig) map[string]RouteConfig {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]RouteConfig, len(in))
	for name, rc := range in {
		rc.Candidates = append([]string(nil), rc.Candidates...)
		if rc.WakeOnDemand != nil {
			wake := *rc.WakeOnDemand
			rc.WakeOnDemand = &wake
		}
		out[name] = rc
	}
	return out
}

// routePlanFor expands a configured route into an ordered, de-duplicated list
// of model/mode identifiers. Static routes optionally append the candidates of
// route:auto; auto routes never recursively expand another route.
func (p *Proxy) routePlanFor(requested string, cm *configMaps) (routePlan, bool) {
	if cm == nil || len(cm.routes) == 0 {
		return routePlan{}, false
	}
	rc, ok := cm.routes[requested]
	if !ok {
		return routePlan{}, false
	}

	plan := routePlan{name: requested}
	appendCandidate := func(identifier string, wake bool) {
		identifier = strings.TrimSpace(identifier)
		if identifier == "" {
			return
		}
		for _, existing := range plan.candidates {
			if existing.identifier == identifier {
				return
			}
		}
		plan.candidates = append(plan.candidates, routeCandidate{identifier: identifier, wakeOnDemand: wake})
	}

	if rc.Auto() {
		plan.fallback = true
		for _, candidate := range rc.Candidates {
			appendCandidate(candidate, rc.WakeOnDemandEnabled())
		}
		plan.candidates = p.activeFirstCandidates(plan.candidates, cm)
		return plan, true
	}

	appendCandidate(rc.Target, true)
	preferredCount := len(plan.candidates)
	if rc.FallbackAuto() {
		if auto, ok := cm.routes["route:auto"]; ok && auto.Auto() {
			plan.fallback = true
			for _, candidate := range auto.Candidates {
				appendCandidate(candidate, auto.WakeOnDemandEnabled())
			}
		}
	}
	if plan.fallback && preferredCount < len(plan.candidates) {
		tail := p.activeFirstCandidates(plan.candidates[preferredCount:], cm)
		combined := make([]routeCandidate, 0, len(plan.candidates))
		combined = append(combined, plan.candidates[:preferredCount]...)
		combined = append(combined, tail...)
		plan.candidates = combined
	}
	return plan, true
}

// activeFirstCandidates prefers already resident, untransitioning models while
// preserving configured order within the active and wakeable groups.
func (p *Proxy) activeFirstCandidates(candidates []routeCandidate, cm *configMaps) []routeCandidate {
	if len(candidates) < 2 || p.manager == nil {
		return candidates
	}
	out := make([]routeCandidate, 0, len(candidates))
	resting := make([]routeCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		canonical := p.canonicalModelWithMaps(candidate.identifier, cm)
		snap, ok := p.manager.ModelSnapshot(canonical)
		if ok && snap.State == driver.StateActive && snap.Transition == "" {
			out = append(out, candidate)
		} else {
			resting = append(resting, candidate)
		}
	}
	return append(out, resting...)
}

type routeFailureKind uint8

const (
	routeFailureAcquire routeFailureKind = iota
	routeFailureUpstream
)

type routeAttemptFailure struct {
	candidate string
	canonical string
	err       error
	modeErr   *modeAccessError
	kind      routeFailureKind
}

func (f routeAttemptFailure) Error() string {
	if f.modeErr != nil {
		return f.modeErr.message
	}
	if f.err != nil {
		return f.err.Error()
	}
	return "candidate unavailable"
}

var errRouteCandidateNotActive = errors.New("candidate is not active and wake_on_demand is disabled")

func (p *Proxy) resolveRouteCandidate(candidate routeCandidate, cm *configMaps) (string, *modeAccessError, error) {
	canonicalHint := p.canonicalModelWithMaps(candidate.identifier, cm)
	canonical, modeErr := p.resolveRequestModelWithMaps(candidate.identifier, cm)
	if modeErr != nil {
		if canonical == "" {
			canonical = canonicalHint
		}
		return canonical, modeErr, nil
	}
	if !candidate.wakeOnDemand && p.manager != nil {
		if snap, ok := p.manager.ModelSnapshot(canonical); ok && snap.State != driver.StateActive {
			return canonical, nil, errRouteCandidateNotActive
		}
	}
	if canonical == "" {
		return "", nil, fmt.Errorf("route candidate %q resolved to an empty model", candidate.identifier)
	}
	return canonical, nil, nil
}
