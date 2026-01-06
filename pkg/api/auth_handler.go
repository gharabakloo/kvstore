package api

import (
	"encoding/json"
	"net/http"
	"net/url"

	"github.com/gharabakloo/kvstore/pkg/security"
)

// AuthHandler provides authentication API endpoints.
type AuthHandler struct {
	auth *security.Authenticator
}

// NewAuthHandler creates a new authentication handler.
func NewAuthHandler(auth *security.Authenticator) *AuthHandler {
	return &AuthHandler{auth: auth}
}

// RegisterRoutes registers authentication routes.
func (h *AuthHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/auth/login", h.handleLogin)
	mux.HandleFunc("/auth/logout", h.handleLogout)
	mux.HandleFunc("/auth/validate", h.handleValidate)
	mux.HandleFunc("/auth/users", h.handleUsers)
	mux.HandleFunc("/auth/users/", h.handleUser)
	mux.HandleFunc("/auth/stats", h.handleStats)
}

// LoginRequest represents a login request.
type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// LoginResponse represents a login response.
type LoginResponse struct {
	Token     string `json:"token"`
	ExpiresAt string `json:"expires_at"`
	Role      string `json:"role"`
}

func (h *AuthHandler) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}

	token, err := h.auth.AuthenticatePassword(req.Username, req.Password)
	if err != nil {
		http.Error(w, "invalid credentials", http.StatusUnauthorized)
		return
	}

	resp := LoginResponse{
		Token:     token.Value,
		ExpiresAt: token.ExpiresAt.Format("2006-01-02T15:04:05Z"),
		Role:      token.Role,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (h *AuthHandler) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	token := security.GetTokenFromContext(r.Context())
	if token != nil {
		h.auth.RevokeToken(token.Value)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"message": "logged out"})
}

func (h *AuthHandler) handleValidate(w http.ResponseWriter, r *http.Request) {
	user := security.GetUserFromContext(r.Context())
	if user == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	resp := map[string]interface{}{
		"valid":    true,
		"username": user.Username,
		"role":     user.Role,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// CreateUserRequest represents a user creation request.
type CreateUserRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Role     string `json:"role"`
}

// UserResponse represents a user in API responses.
type UserResponse struct {
	Username    string `json:"username"`
	Role        string `json:"role"`
	Enabled     bool   `json:"enabled"`
	APIKey      string `json:"api_key,omitempty"`
	CreatedAt   string `json:"created_at"`
	LastLoginAt string `json:"last_login_at,omitempty"`
}

func (h *AuthHandler) handleUsers(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// List users (requires admin permission)
		user := security.GetUserFromContext(r.Context())
		if user != nil {
			if err := h.auth.CheckPermission(user.Username, security.PermissionAdmin); err != nil {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}

		users := h.auth.ListUsers()
		resp := make([]UserResponse, len(users))
		for i, u := range users {
			resp[i] = UserResponse{
				Username:  u.Username,
				Role:      u.Role,
				Enabled:   u.Enabled,
				CreatedAt: u.CreatedAt.Format("2006-01-02T15:04:05Z"),
			}
			if !u.LastLoginAt.IsZero() {
				resp[i].LastLoginAt = u.LastLoginAt.Format("2006-01-02T15:04:05Z")
			}
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)

	case http.MethodPost:
		// Create user (requires admin permission)
		user := security.GetUserFromContext(r.Context())
		if user != nil {
			if err := h.auth.CheckPermission(user.Username, security.PermissionAdmin); err != nil {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}

		var req CreateUserRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}

		if req.Username == "" || req.Password == "" || req.Role == "" {
			http.Error(w, "username, password, and role are required", http.StatusBadRequest)
			return
		}

		newUser, err := h.auth.CreateUser(req.Username, req.Password, req.Role)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		resp := UserResponse{
			Username:  newUser.Username,
			Role:      newUser.Role,
			Enabled:   newUser.Enabled,
			APIKey:    newUser.APIKey,
			CreatedAt: newUser.CreatedAt.Format("2006-01-02T15:04:05Z"),
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(resp)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// UpdateUserRequest represents a user update request.
type UpdateUserRequest struct {
	Password    *string `json:"password,omitempty"`
	Role        *string `json:"role,omitempty"`
	Enabled     *bool   `json:"enabled,omitempty"`
	RegenAPIKey bool    `json:"regenerate_api_key,omitempty"`
}

func (h *AuthHandler) handleUser(w http.ResponseWriter, r *http.Request) {
	// Extract username from path: /auth/users/{username}
	rawUsername := r.URL.Path[len("/auth/users/"):]
	if rawUsername == "" {
		http.Error(w, "username required", http.StatusBadRequest)
		return
	}
	username, err := url.PathUnescape(rawUsername)
	if err != nil {
		http.Error(w, "invalid username encoding", http.StatusBadRequest)
		return
	}

	// Check admin permission for all operations on other users
	currentUser := security.GetUserFromContext(r.Context())
	if currentUser != nil && currentUser.Username != username {
		if err := h.auth.CheckPermission(currentUser.Username, security.PermissionAdmin); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
	}

	switch r.Method {
	case http.MethodGet:
		user, err := h.auth.GetUser(username)
		if err != nil {
			http.Error(w, "user not found", http.StatusNotFound)
			return
		}

		resp := UserResponse{
			Username:  user.Username,
			Role:      user.Role,
			Enabled:   user.Enabled,
			CreatedAt: user.CreatedAt.Format("2006-01-02T15:04:05Z"),
		}
		if !user.LastLoginAt.IsZero() {
			resp.LastLoginAt = user.LastLoginAt.Format("2006-01-02T15:04:05Z")
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)

	case http.MethodPut, http.MethodPatch:
		var req UpdateUserRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}

		if req.Password != nil {
			if err := h.auth.UpdatePassword(username, *req.Password); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}

		if req.Role != nil {
			if err := h.auth.SetUserRole(username, *req.Role); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}

		if req.Enabled != nil {
			if err := h.auth.SetUserEnabled(username, *req.Enabled); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}

		var newAPIKey string
		if req.RegenAPIKey {
			var err error
			newAPIKey, err = h.auth.RegenerateAPIKey(username)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}

		user, err := h.auth.GetUser(username)
		if err != nil {
			http.Error(w, "user not found", http.StatusNotFound)
			return
		}

		resp := UserResponse{
			Username:  user.Username,
			Role:      user.Role,
			Enabled:   user.Enabled,
			CreatedAt: user.CreatedAt.Format("2006-01-02T15:04:05Z"),
		}
		if newAPIKey != "" {
			resp.APIKey = newAPIKey
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)

	case http.MethodDelete:
		if err := h.auth.DeleteUser(username); err != nil {
			if err == security.ErrUserNotFound {
				http.Error(w, "user not found", http.StatusNotFound)
			} else {
				http.Error(w, err.Error(), http.StatusBadRequest)
			}
			return
		}

		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (h *AuthHandler) handleStats(w http.ResponseWriter, r *http.Request) {
	// Check admin permission
	user := security.GetUserFromContext(r.Context())
	if user != nil {
		if err := h.auth.CheckPermission(user.Username, security.PermissionAdmin); err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
	}

	stats := h.auth.Stats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}
