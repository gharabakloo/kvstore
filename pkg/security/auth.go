// Package security provides TLS configuration and authentication for the key-value store.
package security

import (
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/gharabakloo/kvstore/pkg/log"
)

var (
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrTokenExpired       = errors.New("token expired")
	ErrTokenInvalid       = errors.New("invalid token")
	ErrUnauthorized       = errors.New("unauthorized")
	ErrPermissionDenied   = errors.New("permission denied")
	ErrUserNotFound       = errors.New("user not found")
	ErrUserExists         = errors.New("user already exists")
	ErrRateLimited        = errors.New("too many login attempts, try again later")
)

// loginAttempt tracks failed login attempts for rate limiting.
type loginAttempt struct {
	count    int
	lastFail time.Time
}

// loginRateLimiter prevents brute force attacks on login.
type loginRateLimiter struct {
	attempts      map[string]*loginAttempt
	mu            sync.Mutex
	maxAttempts   int           // Max failed attempts before lockout
	lockoutWindow time.Duration // Window to track attempts
	lockoutTime   time.Duration // Duration to lock account after max attempts
}

// newLoginRateLimiter creates a rate limiter for login attempts.
func newLoginRateLimiter() *loginRateLimiter {
	return &loginRateLimiter{
		attempts:      make(map[string]*loginAttempt),
		maxAttempts:   5,
		lockoutWindow: 15 * time.Minute,
		lockoutTime:   15 * time.Minute,
	}
}

// check returns true if the login attempt should be allowed.
func (l *loginRateLimiter) check(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	attempt, exists := l.attempts[key]
	if !exists {
		return true
	}

	// Reset if outside window
	if time.Since(attempt.lastFail) > l.lockoutWindow {
		delete(l.attempts, key)
		return true
	}

	// Check if locked out
	if attempt.count >= l.maxAttempts {
		if time.Since(attempt.lastFail) < l.lockoutTime {
			return false // Still locked out
		}
		// Lockout expired, reset
		delete(l.attempts, key)
		return true
	}

	return true
}

// recordFailure records a failed login attempt.
func (l *loginRateLimiter) recordFailure(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	attempt, exists := l.attempts[key]
	if !exists {
		l.attempts[key] = &loginAttempt{count: 1, lastFail: time.Now()}
		return
	}

	// Reset if outside window
	if time.Since(attempt.lastFail) > l.lockoutWindow {
		l.attempts[key] = &loginAttempt{count: 1, lastFail: time.Now()}
		return
	}

	attempt.count++
	attempt.lastFail = time.Now()
}

// recordSuccess clears failed attempts for a key.
func (l *loginRateLimiter) recordSuccess(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.attempts, key)
}

// TLSConfig holds TLS configuration.
type TLSConfig struct {
	Enabled    bool   `json:"enabled"`
	CertFile   string `json:"cert_file"`   // Server certificate
	KeyFile    string `json:"key_file"`    // Server private key
	CAFile     string `json:"ca_file"`     // CA certificate for client verification
	ClientAuth bool   `json:"client_auth"` // Require client certificates
	MinVersion string `json:"min_version"` // Minimum TLS version (1.2, 1.3)
}

// DefaultTLSConfig returns default TLS configuration.
func DefaultTLSConfig() TLSConfig {
	return TLSConfig{
		Enabled:    false,
		MinVersion: "1.2",
		ClientAuth: false,
	}
}

// BuildTLSConfig creates a tls.Config from the configuration.
func (c *TLSConfig) BuildTLSConfig() (*tls.Config, error) {
	if !c.Enabled {
		return nil, nil
	}

	// Load server certificate
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load server certificate: %w", err)
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	// Set minimum TLS version
	switch c.MinVersion {
	case "1.3":
		tlsConfig.MinVersion = tls.VersionTLS13
	case "1.2":
		tlsConfig.MinVersion = tls.VersionTLS12
	default:
		tlsConfig.MinVersion = tls.VersionTLS12
	}

	// Load CA for client verification
	if c.CAFile != "" {
		caCert, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate: %w", err)
		}

		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caCert) {
			return nil, errors.New("failed to parse CA certificate")
		}
		tlsConfig.ClientCAs = caPool
	}

	// Configure client authentication
	if c.ClientAuth {
		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
	}

	return tlsConfig, nil
}

// BuildClientTLSConfig creates a client TLS configuration.
func (c *TLSConfig) BuildClientTLSConfig() (*tls.Config, error) {
	if !c.Enabled {
		return nil, nil
	}

	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	// Set minimum TLS version
	switch c.MinVersion {
	case "1.3":
		tlsConfig.MinVersion = tls.VersionTLS13
	case "1.2":
		tlsConfig.MinVersion = tls.VersionTLS12
	}

	// Load CA for server verification
	if c.CAFile != "" {
		caCert, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate: %w", err)
		}

		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caCert) {
			return nil, errors.New("failed to parse CA certificate")
		}
		tlsConfig.RootCAs = caPool
	}

	// Load client certificate if client auth is enabled
	if c.ClientAuth && c.CertFile != "" && c.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client certificate: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	return tlsConfig, nil
}

// Permission represents an action that can be performed.
type Permission string

const (
	PermissionRead    Permission = "read"
	PermissionWrite   Permission = "write"
	PermissionDelete  Permission = "delete"
	PermissionAdmin   Permission = "admin"
	PermissionBackup  Permission = "backup"
	PermissionRestore Permission = "restore"
	PermissionCluster Permission = "cluster"
	PermissionMetrics Permission = "metrics"
)

// Role represents a set of permissions.
type Role struct {
	Name        string       `json:"name"`
	Permissions []Permission `json:"permissions"`
}

// Predefined roles
var (
	RoleAdmin = Role{
		Name: "admin",
		Permissions: []Permission{
			PermissionRead, PermissionWrite, PermissionDelete,
			PermissionAdmin, PermissionBackup, PermissionRestore,
			PermissionCluster, PermissionMetrics,
		},
	}

	RoleReadWrite = Role{
		Name: "readwrite",
		Permissions: []Permission{
			PermissionRead, PermissionWrite, PermissionDelete,
		},
	}

	RoleReadOnly = Role{
		Name: "readonly",
		Permissions: []Permission{
			PermissionRead, PermissionMetrics,
		},
	}

	RoleBackup = Role{
		Name: "backup",
		Permissions: []Permission{
			PermissionRead, PermissionBackup, PermissionRestore,
		},
	}
)

// HasPermission checks if a role has a specific permission.
func (r *Role) HasPermission(p Permission) bool {
	for _, perm := range r.Permissions {
		if perm == p || perm == PermissionAdmin {
			return true
		}
	}
	return false
}

// User represents an authenticated user.
type User struct {
	Username     string    `json:"username"`
	PasswordHash string    `json:"password_hash"` // bcrypt hash
	APIKey       string    `json:"api_key"`
	Role         string    `json:"role"`
	Enabled      bool      `json:"enabled"`
	CreatedAt    time.Time `json:"created_at"`
	LastLoginAt  time.Time `json:"last_login_at,omitempty"`
}

// Token represents an authentication token.
type Token struct {
	Value     string    `json:"value"`
	Username  string    `json:"username"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// IsExpired checks if the token is expired.
func (t *Token) IsExpired() bool {
	return time.Now().After(t.ExpiresAt)
}

// AuthConfig holds authentication configuration.
type AuthConfig struct {
	Enabled         bool          `json:"enabled"`
	TokenExpiration time.Duration `json:"token_expiration"`
	APIKeyHeader    string        `json:"api_key_header"`
	TokenHeader     string        `json:"token_header"`
}

// DefaultAuthConfig returns default authentication configuration.
func DefaultAuthConfig() AuthConfig {
	return AuthConfig{
		Enabled:         false,
		TokenExpiration: 24 * time.Hour,
		APIKeyHeader:    "X-API-Key",
		TokenHeader:     "Authorization",
	}
}

// Authenticator handles user authentication.
type Authenticator struct {
	config      AuthConfig
	users       map[string]*User  // username -> user
	tokens      map[string]*Token // token value -> token
	roles       map[string]*Role  // role name -> role
	rateLimiter *loginRateLimiter // Rate limiter for login attempts
	mu          sync.RWMutex

	// Background cleanup
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewAuthenticator creates a new authenticator.
func NewAuthenticator(config AuthConfig) *Authenticator {
	auth := &Authenticator{
		config:      config,
		users:       make(map[string]*User),
		tokens:      make(map[string]*Token),
		roles:       make(map[string]*Role),
		rateLimiter: newLoginRateLimiter(),
		stopCh:      make(chan struct{}),
	}

	// Register predefined roles
	auth.roles["admin"] = &RoleAdmin
	auth.roles["readwrite"] = &RoleReadWrite
	auth.roles["readonly"] = &RoleReadOnly
	auth.roles["backup"] = &RoleBackup

	// Start background token cleanup (every 5 minutes)
	auth.wg.Add(1)
	go auth.tokenCleanupLoop()

	return auth
}

// tokenCleanupLoop periodically cleans up expired tokens.
func (a *Authenticator) tokenCleanupLoop() {
	defer a.wg.Done()

	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if removed := a.CleanupExpiredTokens(); removed > 0 {
				log.Debug("[SECURITY] Cleaned up %d expired tokens", removed)
			}
		case <-a.stopCh:
			return
		}
	}
}

// Stop stops background tasks and cleans up resources.
func (a *Authenticator) Stop() {
	close(a.stopCh)
	a.wg.Wait()
}

// IsEnabled returns whether authentication is enabled.
func (a *Authenticator) IsEnabled() bool {
	return a.config.Enabled
}

// CreateUser creates a new user.
func (a *Authenticator) CreateUser(username, password, role string) (*User, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, exists := a.users[username]; exists {
		return nil, ErrUserExists
	}

	// Verify role exists
	if _, exists := a.roles[role]; !exists {
		return nil, fmt.Errorf("unknown role: %s", role)
	}

	// Generate API key
	apiKey, err := generateRandomString(32)
	if err != nil {
		return nil, fmt.Errorf("generate API key: %w", err)
	}

	user := &User{
		Username:     username,
		PasswordHash: hashPassword(password),
		APIKey:       apiKey,
		Role:         role,
		Enabled:      true,
		CreatedAt:    time.Now(),
	}

	a.users[username] = user
	return user, nil
}

// DeleteUser deletes a user.
func (a *Authenticator) DeleteUser(username string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, exists := a.users[username]; !exists {
		return ErrUserNotFound
	}

	delete(a.users, username)

	// Revoke all tokens for this user
	for tokenValue, token := range a.tokens {
		if token.Username == username {
			delete(a.tokens, tokenValue)
		}
	}

	return nil
}

// GetUser returns a user by username.
func (a *Authenticator) GetUser(username string) (*User, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	user, exists := a.users[username]
	if !exists {
		return nil, ErrUserNotFound
	}
	return user, nil
}

// ListUsers returns all users.
func (a *Authenticator) ListUsers() []*User {
	a.mu.RLock()
	defer a.mu.RUnlock()

	users := make([]*User, 0, len(a.users))
	for _, u := range a.users {
		users = append(users, u)
	}
	return users
}

// UpdatePassword updates a user's password.
func (a *Authenticator) UpdatePassword(username, newPassword string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	user, exists := a.users[username]
	if !exists {
		return ErrUserNotFound
	}

	user.PasswordHash = hashPassword(newPassword)
	return nil
}

// RegenerateAPIKey generates a new API key for a user.
func (a *Authenticator) RegenerateAPIKey(username string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	user, exists := a.users[username]
	if !exists {
		return "", ErrUserNotFound
	}

	apiKey, err := generateRandomString(32)
	if err != nil {
		return "", fmt.Errorf("generate API key: %w", err)
	}

	user.APIKey = apiKey
	return apiKey, nil
}

// SetUserEnabled enables or disables a user.
func (a *Authenticator) SetUserEnabled(username string, enabled bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	user, exists := a.users[username]
	if !exists {
		return ErrUserNotFound
	}

	user.Enabled = enabled

	// If disabling, revoke all tokens
	if !enabled {
		for tokenValue, token := range a.tokens {
			if token.Username == username {
				delete(a.tokens, tokenValue)
			}
		}
	}

	return nil
}

// SetUserRole updates a user's role.
func (a *Authenticator) SetUserRole(username, role string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	user, exists := a.users[username]
	if !exists {
		return ErrUserNotFound
	}

	if _, exists := a.roles[role]; !exists {
		return fmt.Errorf("unknown role: %s", role)
	}

	user.Role = role
	return nil
}

// AuthenticatePassword authenticates a user by username and password.
func (a *Authenticator) AuthenticatePassword(username, password string) (*Token, error) {
	// Check rate limit before attempting authentication
	if !a.rateLimiter.check(username) {
		return nil, ErrRateLimited
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	user, exists := a.users[username]
	if !exists {
		a.rateLimiter.recordFailure(username)
		return nil, ErrInvalidCredentials
	}

	if !user.Enabled {
		a.rateLimiter.recordFailure(username)
		return nil, ErrInvalidCredentials
	}

	if !verifyPassword(password, user.PasswordHash) {
		a.rateLimiter.recordFailure(username)
		return nil, ErrInvalidCredentials
	}

	// Successful login - clear any failed attempts
	a.rateLimiter.recordSuccess(username)

	// Update last login
	user.LastLoginAt = time.Now()

	// Generate token
	return a.createTokenLocked(user)
}

// AuthenticateAPIKey authenticates by API key.
func (a *Authenticator) AuthenticateAPIKey(apiKey string) (*User, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	for _, user := range a.users {
		if subtle.ConstantTimeCompare([]byte(user.APIKey), []byte(apiKey)) == 1 {
			if !user.Enabled {
				return nil, ErrInvalidCredentials
			}
			return user, nil
		}
	}

	return nil, ErrInvalidCredentials
}

// ValidateToken validates a token and returns the associated user info.
func (a *Authenticator) ValidateToken(tokenValue string) (*Token, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	token, exists := a.tokens[tokenValue]
	if !exists {
		return nil, ErrTokenInvalid
	}

	if token.IsExpired() {
		return nil, ErrTokenExpired
	}

	// Verify user still exists and is enabled
	user, exists := a.users[token.Username]
	if !exists || !user.Enabled {
		return nil, ErrTokenInvalid
	}

	return token, nil
}

// RevokeToken revokes a token.
func (a *Authenticator) RevokeToken(tokenValue string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.tokens, tokenValue)
}

// RevokeUserTokens revokes all tokens for a user.
func (a *Authenticator) RevokeUserTokens(username string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	for tokenValue, token := range a.tokens {
		if token.Username == username {
			delete(a.tokens, tokenValue)
		}
	}
}

// GetRole returns a role by name.
func (a *Authenticator) GetRole(name string) (*Role, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	role, exists := a.roles[name]
	return role, exists
}

// CheckPermission checks if a user has a permission.
func (a *Authenticator) CheckPermission(username string, permission Permission) error {
	a.mu.RLock()
	defer a.mu.RUnlock()

	user, exists := a.users[username]
	if !exists {
		return ErrUserNotFound
	}

	if !user.Enabled {
		return ErrUnauthorized
	}

	role, exists := a.roles[user.Role]
	if !exists {
		return ErrUnauthorized
	}

	if !role.HasPermission(permission) {
		return ErrPermissionDenied
	}

	return nil
}

// CleanupExpiredTokens removes expired tokens.
func (a *Authenticator) CleanupExpiredTokens() int {
	a.mu.Lock()
	defer a.mu.Unlock()

	removed := 0
	for tokenValue, token := range a.tokens {
		if token.IsExpired() {
			delete(a.tokens, tokenValue)
			removed++
		}
	}
	return removed
}

// Stats returns authentication statistics.
type AuthStats struct {
	Enabled       bool `json:"enabled"`
	UserCount     int  `json:"user_count"`
	ActiveTokens  int  `json:"active_tokens"`
	ExpiredTokens int  `json:"expired_tokens"`
}

func (a *Authenticator) Stats() AuthStats {
	a.mu.RLock()
	defer a.mu.RUnlock()

	active := 0
	expired := 0
	for _, token := range a.tokens {
		if token.IsExpired() {
			expired++
		} else {
			active++
		}
	}

	return AuthStats{
		Enabled:       a.config.Enabled,
		UserCount:     len(a.users),
		ActiveTokens:  active,
		ExpiredTokens: expired,
	}
}

// createTokenLocked creates a new token (must hold lock).
func (a *Authenticator) createTokenLocked(user *User) (*Token, error) {
	tokenValue, err := generateRandomString(64)
	if err != nil {
		return nil, fmt.Errorf("generate token: %w", err)
	}

	token := &Token{
		Value:     tokenValue,
		Username:  user.Username,
		Role:      user.Role,
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(a.config.TokenExpiration),
	}

	a.tokens[tokenValue] = token
	return token, nil
}

// Helper functions

// bcryptCost is the work factor for bcrypt hashing.
// Cost of 12 provides good security while keeping hashing time reasonable (~250ms).
const bcryptCost = 12

func hashPassword(password string) string {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		// This should only fail if cost is invalid or password is too long (>72 bytes)
		// In production, consider returning error instead of panicking
		panic(fmt.Sprintf("bcrypt hash failed: %v", err))
	}
	return string(hash)
}

func verifyPassword(password, hash string) bool {
	err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(password))
	return err == nil
}

func generateRandomString(length int) (string, error) {
	bytes := make([]byte, length)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes)[:length], nil
}
