package config

import (
	"fmt"
	"sort"
	"strings"
)

// RouteConfig describes a client-facing route. A route with target is a
// preferred static lane; a route with candidates is an availability-based auto
// route. Route names are exact model identifiers presented to clients.
type RouteConfig struct {
	Target       string   `yaml:"target,omitempty"`
	Fallback     string   `yaml:"fallback,omitempty"`
	Candidates   []string `yaml:"candidates,omitempty"`
	Policy       string   `yaml:"policy,omitempty"`
	WakeOnDemand *bool    `yaml:"wake_on_demand,omitempty"`
}

// Auto reports whether the route selects among candidates instead of using a
// single static target.
func (r RouteConfig) Auto() bool { return len(r.Candidates) > 0 }

// WakeOnDemandEnabled reports whether an auto route may wake an unloaded
// candidate. The default is true; false restricts selection to active models.
func (r RouteConfig) WakeOnDemandEnabled() bool {
	if r.WakeOnDemand == nil {
		return true
	}
	return *r.WakeOnDemand
}

// FallbackAuto reports whether a static route should use route:auto after its
// preferred target is unavailable. Both "auto" and "route:auto" are accepted
// as the shorthand and fully-qualified spelling.
func (r RouteConfig) FallbackAuto() bool {
	fallback := strings.TrimSpace(r.Fallback)
	return fallback == "auto" || fallback == "route:auto"
}

func (c *Config) routeReferenceModels(identifier string) []string {
	for _, model := range c.Models {
		if model.Name == identifier {
			return []string{model.Name}
		}
		for _, alias := range model.Aliases {
			if strings.TrimSpace(alias) == identifier {
				return []string{model.Name}
			}
		}
	}
	for name, mode := range c.Modes {
		alias := strings.TrimSpace(mode.Alias)
		if alias == "" {
			alias = name
		}
		if name != identifier && alias != identifier {
			continue
		}
		out := make([]string, 0, len(mode.Options))
		for _, modelID := range mode.Options {
			out = append(out, modelID)
		}
		return out
	}
	return nil
}

func (c *Config) validateRoutes(identifierOwner map[string]string) error {
	if len(c.Routes) == 0 {
		return nil
	}

	names := make([]string, 0, len(c.Routes))
	for name := range c.Routes {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if strings.TrimSpace(name) == "" || strings.TrimSpace(name) != name {
			return fmt.Errorf("routes: invalid route name %q", name)
		}
		if owner, clash := identifierOwner[name]; clash {
			return fmt.Errorf("routes[%q]: name collides with %s", name, owner)
		}
		rc := c.Routes[name]
		target := strings.TrimSpace(rc.Target)
		auto := rc.Auto()
		if target != "" && auto {
			return fmt.Errorf("routes[%q]: target and candidates are mutually exclusive", name)
		}
		if target == "" && !auto {
			return fmt.Errorf("routes[%q]: target or candidates is required", name)
		}
		if rc.Policy != "" && rc.Policy != "first-available" {
			return fmt.Errorf("routes[%q]: unsupported policy %q (want first-available)", name, rc.Policy)
		}
		if !auto && rc.Policy != "" {
			return fmt.Errorf("routes[%q]: policy is only valid on an auto route", name)
		}
		if !auto && rc.WakeOnDemand != nil {
			return fmt.Errorf("routes[%q]: wake_on_demand is only valid on an auto route", name)
		}
		fallback := strings.TrimSpace(rc.Fallback)
		if fallback != "" && fallback != "none" && !rc.FallbackAuto() {
			return fmt.Errorf("routes[%q]: unsupported fallback %q (want none or auto)", name, fallback)
		}
		if auto && fallback != "" {
			return fmt.Errorf("routes[%q]: auto routes cannot have a fallback", name)
		}

		if auto {
			seen := make(map[string]struct{}, len(rc.Candidates))
			for i, candidate := range rc.Candidates {
				candidate = strings.TrimSpace(candidate)
				if candidate == "" {
					return fmt.Errorf("routes[%q]: candidates[%d] must not be empty", name, i)
				}
				if _, duplicate := seen[candidate]; duplicate {
					return fmt.Errorf("routes[%q]: duplicate candidate %q", name, candidate)
				}
				seen[candidate] = struct{}{}
				if _, isRoute := c.Routes[candidate]; isRoute {
					return fmt.Errorf("routes[%q]: candidate %q is a route; candidates must be model or mode identifiers", name, candidate)
				}
				if _, ok := identifierOwner[candidate]; !ok {
					return fmt.Errorf("routes[%q]: candidate %q references an unknown model or mode", name, candidate)
				}
			}
			continue
		}

		if _, isRoute := c.Routes[target]; isRoute {
			return fmt.Errorf("routes[%q]: target %q is a route; targets must be model or mode identifiers", name, target)
		}
		if _, ok := identifierOwner[target]; !ok {
			return fmt.Errorf("routes[%q]: target %q references an unknown model or mode", name, target)
		}
	}

	for _, name := range names {
		rc := c.Routes[name]
		if !rc.FallbackAuto() {
			continue
		}
		auto, ok := c.Routes["route:auto"]
		if !ok || !auto.Auto() {
			return fmt.Errorf("routes[%q]: fallback auto requires an auto route named route:auto", name)
		}
	}
	return nil
}
