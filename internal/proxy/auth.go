package proxy

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// AuthOptions holds optional bearer tokens for the three route scopes.
// Empty values disable authentication for that scope.
type AuthOptions struct {
	APIKeys      []string
	AdminToken   string
	ClusterToken string
}

func bearerToken(r *http.Request) (string, bool) {
	raw := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(raw) < 7 || !strings.EqualFold(raw[:7], "Bearer ") {
		return "", false
	}
	token := strings.TrimSpace(raw[7:])
	if token == "" {
		return "", false
	}
	return token, true
}

func tokenMatches(token, want string) bool {
	if want == "" || len(token) != len(want) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1
}

func (a AuthOptions) authorizedAny(r *http.Request, allowed []string) bool {
	token, ok := bearerToken(r)
	if !ok {
		return false
	}
	for _, want := range allowed {
		if tokenMatches(token, want) {
			return true
		}
	}
	return false
}

func (p *Proxy) requireInferenceAuth(next http.Handler) http.Handler {
	if len(p.auth.APIKeys) == 0 {
		return next
	}
	allowed := make([]string, 0, len(p.auth.APIKeys)+1)
	allowed = append(allowed, p.auth.APIKeys...)
	if p.auth.AdminToken != "" {
		allowed = append(allowed, p.auth.AdminToken)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !p.auth.authorizedAny(r, allowed) {
			writeAPIError(w, http.StatusUnauthorized, "invalid or missing API key", "authentication_error", "invalid_api_key", "")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (p *Proxy) requireAdminAuth(next http.Handler) http.Handler {
	if p.auth.AdminToken == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !p.auth.authorizedAny(r, []string{p.auth.AdminToken}) {
			writeAPIError(w, http.StatusUnauthorized, "invalid or missing admin token", "authentication_error", "invalid_api_key", "")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (p *Proxy) requireClusterAuth(next http.Handler) http.Handler {
	if p.auth.ClusterToken == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !p.auth.authorizedAny(r, []string{p.auth.ClusterToken}) {
			writeAPIError(w, http.StatusUnauthorized, "invalid or missing cluster token", "authentication_error", "invalid_api_key", "")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (p *Proxy) adminAuthHeader() string {
	if p.auth.AdminToken == "" {
		return ""
	}
	return "Bearer " + p.auth.AdminToken
}
