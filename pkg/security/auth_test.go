package security

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAuthenticator_CreateUser(t *testing.T) {
	auth := NewAuthenticator(DefaultAuthConfig())

	user, err := auth.CreateUser("testuser", "password123", "readonly")
	if err != nil {
		t.Fatalf("CreateUser failed: %v", err)
	}

	if user.Username != "testuser" {
		t.Errorf("Expected username 'testuser', got '%s'", user.Username)
	}
	if user.Role != "readonly" {
		t.Errorf("Expected role 'readonly', got '%s'", user.Role)
	}
	if user.APIKey == "" {
		t.Error("Expected API key to be generated")
	}
	if !user.Enabled {
		t.Error("Expected user to be enabled by default")
	}

	// Try creating duplicate user
	_, err = auth.CreateUser("testuser", "password456", "readonly")
	if err != ErrUserExists {
		t.Errorf("Expected ErrUserExists, got %v", err)
	}
}

func TestAuthenticator_DeleteUser(t *testing.T) {
	auth := NewAuthenticator(DefaultAuthConfig())

	auth.CreateUser("testuser", "password123", "readonly")

	if err := auth.DeleteUser("testuser"); err != nil {
		t.Fatalf("DeleteUser failed: %v", err)
	}

	if err := auth.DeleteUser("testuser"); err != ErrUserNotFound {
		t.Errorf("Expected ErrUserNotFound, got %v", err)
	}
}

func TestAuthenticator_AuthenticatePassword(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	auth.CreateUser("testuser", "password123", "readonly")

	// Valid credentials
	token, err := auth.AuthenticatePassword("testuser", "password123")
	if err != nil {
		t.Fatalf("AuthenticatePassword failed: %v", err)
	}
	if token == nil {
		t.Fatal("Expected token to be returned")
	}
	if token.Username != "testuser" {
		t.Errorf("Expected username 'testuser', got '%s'", token.Username)
	}

	// Invalid password
	_, err = auth.AuthenticatePassword("testuser", "wrongpassword")
	if err != ErrInvalidCredentials {
		t.Errorf("Expected ErrInvalidCredentials, got %v", err)
	}

	// Invalid username
	_, err = auth.AuthenticatePassword("nonexistent", "password123")
	if err != ErrInvalidCredentials {
		t.Errorf("Expected ErrInvalidCredentials, got %v", err)
	}
}

func TestAuthenticator_AuthenticateAPIKey(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	user, _ := auth.CreateUser("testuser", "password123", "readonly")

	// Valid API key
	authUser, err := auth.AuthenticateAPIKey(user.APIKey)
	if err != nil {
		t.Fatalf("AuthenticateAPIKey failed: %v", err)
	}
	if authUser.Username != "testuser" {
		t.Errorf("Expected username 'testuser', got '%s'", authUser.Username)
	}

	// Invalid API key
	_, err = auth.AuthenticateAPIKey("invalid-api-key")
	if err != ErrInvalidCredentials {
		t.Errorf("Expected ErrInvalidCredentials, got %v", err)
	}
}

func TestAuthenticator_ValidateToken(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	config.TokenExpiration = 1 * time.Hour
	auth := NewAuthenticator(config)

	auth.CreateUser("testuser", "password123", "readonly")
	token, _ := auth.AuthenticatePassword("testuser", "password123")

	// Valid token
	validatedToken, err := auth.ValidateToken(token.Value)
	if err != nil {
		t.Fatalf("ValidateToken failed: %v", err)
	}
	if validatedToken.Username != "testuser" {
		t.Errorf("Expected username 'testuser', got '%s'", validatedToken.Username)
	}

	// Invalid token
	_, err = auth.ValidateToken("invalid-token")
	if err != ErrTokenInvalid {
		t.Errorf("Expected ErrTokenInvalid, got %v", err)
	}
}

func TestAuthenticator_TokenExpiration(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	config.TokenExpiration = 1 * time.Millisecond // Very short expiration
	auth := NewAuthenticator(config)

	auth.CreateUser("testuser", "password123", "readonly")
	token, _ := auth.AuthenticatePassword("testuser", "password123")

	// Wait for token to expire
	time.Sleep(10 * time.Millisecond)

	_, err := auth.ValidateToken(token.Value)
	if err != ErrTokenExpired {
		t.Errorf("Expected ErrTokenExpired, got %v", err)
	}
}

func TestAuthenticator_RevokeToken(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	auth.CreateUser("testuser", "password123", "readonly")
	token, _ := auth.AuthenticatePassword("testuser", "password123")

	// Revoke token
	auth.RevokeToken(token.Value)

	_, err := auth.ValidateToken(token.Value)
	if err != ErrTokenInvalid {
		t.Errorf("Expected ErrTokenInvalid after revoke, got %v", err)
	}
}

func TestAuthenticator_DisabledUser(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	user, _ := auth.CreateUser("testuser", "password123", "readonly")

	// Disable user
	auth.SetUserEnabled("testuser", false)

	// Password auth should fail
	_, err := auth.AuthenticatePassword("testuser", "password123")
	if err != ErrInvalidCredentials {
		t.Errorf("Expected ErrInvalidCredentials for disabled user, got %v", err)
	}

	// API key auth should fail
	_, err = auth.AuthenticateAPIKey(user.APIKey)
	if err != ErrInvalidCredentials {
		t.Errorf("Expected ErrInvalidCredentials for disabled user API key, got %v", err)
	}
}

func TestAuthenticator_CheckPermission(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	// Create users with different roles
	auth.CreateUser("admin", "password123", "admin")
	auth.CreateUser("reader", "password123", "readonly")
	auth.CreateUser("writer", "password123", "readwrite")

	tests := []struct {
		username   string
		permission Permission
		expectErr  bool
	}{
		{"admin", PermissionRead, false},
		{"admin", PermissionWrite, false},
		{"admin", PermissionAdmin, false},
		{"admin", PermissionBackup, false},

		{"reader", PermissionRead, false},
		{"reader", PermissionWrite, true},
		{"reader", PermissionAdmin, true},

		{"writer", PermissionRead, false},
		{"writer", PermissionWrite, false},
		{"writer", PermissionDelete, false},
		{"writer", PermissionAdmin, true},
		{"writer", PermissionBackup, true},
	}

	for _, tt := range tests {
		err := auth.CheckPermission(tt.username, tt.permission)
		hasErr := err != nil
		if hasErr != tt.expectErr {
			t.Errorf("CheckPermission(%s, %s): expected error=%v, got error=%v",
				tt.username, tt.permission, tt.expectErr, err)
		}
	}
}

func TestAuthenticator_UpdatePassword(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	auth.CreateUser("testuser", "oldpassword", "readonly")

	if err := auth.UpdatePassword("testuser", "newpassword"); err != nil {
		t.Fatalf("UpdatePassword failed: %v", err)
	}

	// Old password should fail
	_, err := auth.AuthenticatePassword("testuser", "oldpassword")
	if err != ErrInvalidCredentials {
		t.Error("Old password should not work")
	}

	// New password should work
	_, err = auth.AuthenticatePassword("testuser", "newpassword")
	if err != nil {
		t.Errorf("New password should work: %v", err)
	}
}

func TestAuthenticator_RegenerateAPIKey(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)

	user, _ := auth.CreateUser("testuser", "password123", "readonly")
	oldAPIKey := user.APIKey

	newAPIKey, err := auth.RegenerateAPIKey("testuser")
	if err != nil {
		t.Fatalf("RegenerateAPIKey failed: %v", err)
	}

	if newAPIKey == oldAPIKey {
		t.Error("New API key should be different from old one")
	}

	// Old API key should fail
	_, err = auth.AuthenticateAPIKey(oldAPIKey)
	if err != ErrInvalidCredentials {
		t.Error("Old API key should not work")
	}

	// New API key should work
	_, err = auth.AuthenticateAPIKey(newAPIKey)
	if err != nil {
		t.Errorf("New API key should work: %v", err)
	}
}

func TestAuthMiddleware_NoAuth(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)
	middleware := NewAuthMiddleware(auth, config)

	handler := middleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/test", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("Expected 401, got %d", rec.Code)
	}
}

func TestAuthMiddleware_APIKey(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)
	middleware := NewAuthMiddleware(auth, config)

	user, _ := auth.CreateUser("testuser", "password123", "readonly")

	handler := middleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctxUser := GetUserFromContext(r.Context())
		if ctxUser == nil {
			t.Error("Expected user in context")
		}
		if ctxUser.Username != "testuser" {
			t.Errorf("Expected username 'testuser', got '%s'", ctxUser.Username)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-API-Key", user.APIKey)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected 200, got %d", rec.Code)
	}
}

func TestAuthMiddleware_BearerToken(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)
	middleware := NewAuthMiddleware(auth, config)

	auth.CreateUser("testuser", "password123", "readonly")
	token, _ := auth.AuthenticatePassword("testuser", "password123")

	handler := middleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctxUser := GetUserFromContext(r.Context())
		if ctxUser == nil {
			t.Error("Expected user in context")
		}
		ctxToken := GetTokenFromContext(r.Context())
		if ctxToken == nil {
			t.Error("Expected token in context")
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Authorization", "Bearer "+token.Value)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected 200, got %d", rec.Code)
	}
}

func TestAuthMiddleware_PublicPath(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	auth := NewAuthenticator(config)
	middleware := NewAuthMiddleware(auth, config)
	middleware.SetPublicPaths("/health", "/ready")

	handler := middleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Public path should not require auth
	req := httptest.NewRequest("GET", "/health", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected 200 for public path, got %d", rec.Code)
	}

	// Non-public path should require auth
	req = httptest.NewRequest("GET", "/private", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("Expected 401 for non-public path, got %d", rec.Code)
	}
}

func TestAuthMiddleware_Disabled(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = false // Auth disabled
	auth := NewAuthenticator(config)
	middleware := NewAuthMiddleware(auth, config)

	handler := middleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Should pass through without auth when disabled
	req := httptest.NewRequest("GET", "/test", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected 200 when auth disabled, got %d", rec.Code)
	}
}

func TestIPWhitelistMiddleware(t *testing.T) {
	middleware := NewIPWhitelistMiddleware([]string{"127.0.0.1", "192.168.1.1"})

	handler := middleware.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Allowed IP
	req := httptest.NewRequest("GET", "/test", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected 200 for whitelisted IP, got %d", rec.Code)
	}

	// Blocked IP
	req = httptest.NewRequest("GET", "/test", nil)
	req.RemoteAddr = "10.0.0.1:12345"
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Errorf("Expected 403 for non-whitelisted IP, got %d", rec.Code)
	}
}

func TestRole_HasPermission(t *testing.T) {
	tests := []struct {
		role       Role
		permission Permission
		expected   bool
	}{
		{RoleAdmin, PermissionRead, true},
		{RoleAdmin, PermissionAdmin, true},
		{RoleReadOnly, PermissionRead, true},
		{RoleReadOnly, PermissionWrite, false},
		{RoleReadWrite, PermissionRead, true},
		{RoleReadWrite, PermissionWrite, true},
		{RoleReadWrite, PermissionAdmin, false},
		{RoleBackup, PermissionBackup, true},
		{RoleBackup, PermissionWrite, false},
	}

	for _, tt := range tests {
		result := tt.role.HasPermission(tt.permission)
		if result != tt.expected {
			t.Errorf("Role %s HasPermission(%s): expected %v, got %v",
				tt.role.Name, tt.permission, tt.expected, result)
		}
	}
}

func TestAuthenticator_CleanupExpiredTokens(t *testing.T) {
	config := DefaultAuthConfig()
	config.Enabled = true
	config.TokenExpiration = 1 * time.Millisecond
	auth := NewAuthenticator(config)

	auth.CreateUser("testuser", "password123", "readonly")

	// Create some tokens
	auth.AuthenticatePassword("testuser", "password123")
	auth.AuthenticatePassword("testuser", "password123")
	auth.AuthenticatePassword("testuser", "password123")

	// Wait for expiration
	time.Sleep(10 * time.Millisecond)

	removed := auth.CleanupExpiredTokens()
	if removed != 3 {
		t.Errorf("Expected 3 tokens removed, got %d", removed)
	}
}
