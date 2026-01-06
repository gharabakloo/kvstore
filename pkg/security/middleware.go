package security

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// ContextKey is a type for context keys.
type ContextKey string

const (
	// ContextKeyUser is the context key for authenticated user.
	ContextKeyUser ContextKey = "user"
	// ContextKeyToken is the context key for the authentication token.
	ContextKeyToken ContextKey = "token"
)

// AuthMiddleware provides HTTP authentication middleware.
type AuthMiddleware struct {
	auth         *Authenticator
	apiKeyHeader string
	tokenHeader  string
	publicPaths  map[string]bool
	skipPaths    []string
}

// NewAuthMiddleware creates a new authentication middleware.
func NewAuthMiddleware(auth *Authenticator, config AuthConfig) *AuthMiddleware {
	return &AuthMiddleware{
		auth:         auth,
		apiKeyHeader: config.APIKeyHeader,
		tokenHeader:  config.TokenHeader,
		publicPaths:  make(map[string]bool),
		skipPaths:    []string{},
	}
}

// SetPublicPaths sets paths that don't require authentication.
func (m *AuthMiddleware) SetPublicPaths(paths ...string) {
	for _, path := range paths {
		m.publicPaths[path] = true
	}
}

// AddSkipPrefix adds a path prefix that skips authentication.
func (m *AuthMiddleware) AddSkipPrefix(prefix string) {
	m.skipPaths = append(m.skipPaths, prefix)
}

// Middleware returns the authentication middleware handler.
func (m *AuthMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Skip if authentication is disabled
		if !m.auth.IsEnabled() {
			next.ServeHTTP(w, r)
			return
		}

		// Check if path is public
		if m.isPublicPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		// Try API key authentication first
		apiKey := r.Header.Get(m.apiKeyHeader)
		if apiKey != "" {
			user, err := m.auth.AuthenticateAPIKey(apiKey)
			if err != nil {
				log.Warn("[AUTH] API key authentication failed: %v", err)
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}

			ctx := context.WithValue(r.Context(), ContextKeyUser, user)
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// Try token authentication
		authHeader := r.Header.Get(m.tokenHeader)
		if authHeader != "" {
			tokenValue := extractBearerToken(authHeader)
			if tokenValue != "" {
				token, err := m.auth.ValidateToken(tokenValue)
				if err != nil {
					log.Warn("[AUTH] Token authentication failed: %v", err)
					http.Error(w, "Unauthorized", http.StatusUnauthorized)
					return
				}

				// Get user for context
				user, _ := m.auth.GetUser(token.Username)

				ctx := r.Context()
				ctx = context.WithValue(ctx, ContextKeyUser, user)
				ctx = context.WithValue(ctx, ContextKeyToken, token)
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
		}

		// No authentication provided
		log.Debug("[AUTH] No authentication provided for %s %s", r.Method, r.URL.Path)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	})
}

// RequirePermission returns middleware that requires a specific permission.
func (m *AuthMiddleware) RequirePermission(permission Permission) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Skip if authentication is disabled
			if !m.auth.IsEnabled() {
				next.ServeHTTP(w, r)
				return
			}

			user := GetUserFromContext(r.Context())
			if user == nil {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}

			if err := m.auth.CheckPermission(user.Username, permission); err != nil {
				log.Warn("[AUTH] Permission denied for %s: %v (required: %s)",
					user.Username, err, permission)
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func (m *AuthMiddleware) isPublicPath(path string) bool {
	if m.publicPaths[path] {
		return true
	}

	for _, prefix := range m.skipPaths {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}

	return false
}

func extractBearerToken(authHeader string) string {
	if strings.HasPrefix(authHeader, "Bearer ") {
		return strings.TrimPrefix(authHeader, "Bearer ")
	}
	return ""
}

// GetUserFromContext extracts the authenticated user from context.
func GetUserFromContext(ctx context.Context) *User {
	if user, ok := ctx.Value(ContextKeyUser).(*User); ok {
		return user
	}
	return nil
}

// GetTokenFromContext extracts the authentication token from context.
func GetTokenFromContext(ctx context.Context) *Token {
	if token, ok := ctx.Value(ContextKeyToken).(*Token); ok {
		return token
	}
	return nil
}

// IPWhitelistMiddleware restricts access to specific IP addresses.
type IPWhitelistMiddleware struct {
	whitelist      map[string]bool
	trustedProxies map[string]bool // Only trust X-Forwarded-For from these IPs
	enabled        bool
}

// NewIPWhitelistMiddleware creates a new IP whitelist middleware.
func NewIPWhitelistMiddleware(ips []string) *IPWhitelistMiddleware {
	return NewIPWhitelistMiddlewareWithProxies(ips, nil)
}

// NewIPWhitelistMiddlewareWithProxies creates an IP whitelist middleware with trusted proxies.
// Only requests from trustedProxies will have X-Forwarded-For headers respected.
// If trustedProxies is empty, X-Forwarded-For is trusted from any source (less secure).
func NewIPWhitelistMiddlewareWithProxies(ips []string, trustedProxies []string) *IPWhitelistMiddleware {
	whitelist := make(map[string]bool)
	for _, ip := range ips {
		whitelist[ip] = true
	}

	proxies := make(map[string]bool)
	for _, ip := range trustedProxies {
		proxies[ip] = true
	}

	return &IPWhitelistMiddleware{
		whitelist:      whitelist,
		trustedProxies: proxies,
		enabled:        len(ips) > 0,
	}
}

// Middleware returns the IP whitelist middleware handler.
func (m *IPWhitelistMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !m.enabled {
			next.ServeHTTP(w, r)
			return
		}

		clientIP := m.getClientIP(r)
		if !m.whitelist[clientIP] {
			log.Warn("[SECURITY] IP not whitelisted: %s", clientIP)
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// getClientIP extracts the client IP, respecting X-Forwarded-For only from trusted proxies.
func (m *IPWhitelistMiddleware) getClientIP(r *http.Request) string {
	// Get the direct remote address first
	directIP := extractIP(r.RemoteAddr)

	// Only trust proxy headers if trustedProxies is configured and the direct connection is from a trusted proxy
	// If trustedProxies is empty, we trust proxy headers from any source (backward compatible but less secure)
	trustProxyHeaders := len(m.trustedProxies) == 0 || m.trustedProxies[directIP]

	if trustProxyHeaders {
		// Check X-Forwarded-For header
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			return strings.TrimSpace(parts[0])
		}

		// Check X-Real-IP header
		if xri := r.Header.Get("X-Real-IP"); xri != "" {
			return xri
		}
	}

	return directIP
}

// extractIP extracts the IP from an address string (removes port).
func extractIP(addr string) string {
	if colonIdx := strings.LastIndex(addr, ":"); colonIdx != -1 {
		return addr[:colonIdx]
	}
	return addr
}

// getClientIP is a standalone function for backward compatibility.
// WARNING: This trusts X-Forwarded-For from any source - use IPWhitelistMiddleware for security.
func getClientIP(r *http.Request) string {
	// Check X-Forwarded-For header
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		return strings.TrimSpace(parts[0])
	}

	// Check X-Real-IP header
	if xri := r.Header.Get("X-Real-IP"); xri != "" {
		return xri
	}

	// Fall back to RemoteAddr
	return extractIP(r.RemoteAddr)
}

// RateLimitByUserMiddleware rate limits by authenticated user.
type RateLimitByUserMiddleware struct {
	limiter func(username string) bool
}

// NewRateLimitByUserMiddleware creates a user-based rate limiter.
func NewRateLimitByUserMiddleware(limiter func(username string) bool) *RateLimitByUserMiddleware {
	return &RateLimitByUserMiddleware{limiter: limiter}
}

// Middleware returns the rate limit middleware handler.
func (m *RateLimitByUserMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user := GetUserFromContext(r.Context())
		username := "anonymous"
		if user != nil {
			username = user.Username
		}

		if !m.limiter(username) {
			log.Warn("[RATE-LIMIT] User %s rate limited", username)
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// AuditLogMiddleware logs all requests for auditing.
type AuditLogMiddleware struct {
	logger func(entry AuditLogEntry)
}

// AuditLogEntry represents an audit log entry.
type AuditLogEntry struct {
	Timestamp  string `json:"timestamp"`
	Method     string `json:"method"`
	Path       string `json:"path"`
	Username   string `json:"username"`
	ClientIP   string `json:"client_ip"`
	StatusCode int    `json:"status_code"`
	Duration   string `json:"duration"`
}

// NewAuditLogMiddleware creates an audit log middleware.
func NewAuditLogMiddleware(logger func(entry AuditLogEntry)) *AuditLogMiddleware {
	return &AuditLogMiddleware{logger: logger}
}

// Middleware returns the audit log middleware handler.
func (m *AuditLogMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Wrap response writer to capture status code
		wrapped := &statusResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(wrapped, r)

		// Log after request completes
		user := GetUserFromContext(r.Context())
		username := "anonymous"
		if user != nil {
			username = user.Username
		}

		entry := AuditLogEntry{
			Timestamp:  time.Now().Format(time.RFC3339),
			Method:     r.Method,
			Path:       r.URL.Path,
			Username:   username,
			ClientIP:   getClientIP(r),
			StatusCode: wrapped.statusCode,
			Duration:   time.Since(start).String(),
		}

		m.logger(entry)
	})
}

type statusResponseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (w *statusResponseWriter) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}
