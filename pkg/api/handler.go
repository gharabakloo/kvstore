// Package api provides HTTP API handlers for the key-value store.
package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/gharabakloo/kvstore/pkg/cluster"
	"github.com/gharabakloo/kvstore/pkg/log"
	"github.com/gharabakloo/kvstore/pkg/metrics"
	"github.com/gharabakloo/kvstore/pkg/ratelimit"
	"github.com/gharabakloo/kvstore/pkg/security"
	"github.com/gharabakloo/kvstore/pkg/storage"
)

// Handler provides HTTP handlers for the KV store.
type Handler struct {
	node             *cluster.Node
	readTimeout      time.Duration
	writeTimeout     time.Duration
	metricsCollector *metrics.Collector
	authenticator    *security.Authenticator
}

// NewHandler creates a new API handler.
func NewHandler(node *cluster.Node, readTimeout, writeTimeout time.Duration) *Handler {
	return &Handler{
		node:             node,
		readTimeout:      readTimeout,
		writeTimeout:     writeTimeout,
		metricsCollector: metrics.NewCollector(node),
	}
}

// SetAuthenticator sets the authenticator for permission checks.
func (h *Handler) SetAuthenticator(auth *security.Authenticator) {
	h.authenticator = auth
}

// requirePermission wraps a handler function with permission checking.
func (h *Handler) requirePermission(permission security.Permission, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Skip permission check if auth is disabled
		if h.authenticator == nil || !h.authenticator.IsEnabled() {
			handler(w, r)
			return
		}

		user := security.GetUserFromContext(r.Context())
		if user == nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		if err := h.authenticator.CheckPermission(user.Username, permission); err != nil {
			http.Error(w, "forbidden: "+string(permission)+" permission required", http.StatusForbidden)
			return
		}

		handler(w, r)
	}
}

// RegisterRoutes registers all HTTP routes.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	// Key-value operations (read/write permissions checked per method)
	mux.HandleFunc("/kv/", h.handleKV)
	mux.HandleFunc("/kv", h.handleKV)

	// Range query operations (read permission)
	mux.HandleFunc("/range", h.requirePermission(security.PermissionRead, h.handleRange))
	mux.HandleFunc("/prefix", h.requirePermission(security.PermissionRead, h.handlePrefix))
	mux.HandleFunc("/keys", h.requirePermission(security.PermissionRead, h.handleKeys))
	mux.HandleFunc("/scan", h.requirePermission(security.PermissionRead, h.handleScan))

	// Batch operations
	mux.HandleFunc("/batch/get", h.requirePermission(security.PermissionRead, h.handleBatchGet))
	mux.HandleFunc("/batch/put", h.requirePermission(security.PermissionWrite, h.handleBatchPut))

	// Health and stats (public - no auth required, handled by middleware)
	mux.HandleFunc("/health", h.handleHealth)
	mux.HandleFunc("/ready", h.handleReady)
	mux.HandleFunc("/stats", h.requirePermission(security.PermissionMetrics, h.handleStats))
	mux.HandleFunc("/metrics", h.handleMetrics) // Public for Prometheus scraping

	// Cluster info (requires cluster permission)
	mux.HandleFunc("/cluster/members", h.requirePermission(security.PermissionCluster, h.handleMembers))
	mux.HandleFunc("/cluster/ring", h.requirePermission(security.PermissionCluster, h.handleRing))

	// Anti-entropy (requires cluster permission)
	mux.HandleFunc("/anti-entropy/trigger", h.requirePermission(security.PermissionCluster, h.handleAntiEntropyTrigger))
	mux.HandleFunc("/anti-entropy/stats", h.requirePermission(security.PermissionCluster, h.handleAntiEntropyStats))
	mux.HandleFunc("/anti-entropy/ratelimit", h.requirePermission(security.PermissionCluster, h.handleAntiEntropyRateLimit))

	// Backup/Restore (requires backup/restore permissions)
	mux.HandleFunc("/backup", h.requirePermission(security.PermissionBackup, h.handleBackup))
	mux.HandleFunc("/backup/list", h.requirePermission(security.PermissionBackup, h.handleBackupList))
	mux.HandleFunc("/backup/validate", h.requirePermission(security.PermissionBackup, h.handleBackupValidate))
	mux.HandleFunc("/backup/progress", h.requirePermission(security.PermissionBackup, h.handleBackupProgress))
	mux.HandleFunc("/restore", h.requirePermission(security.PermissionRestore, h.handleRestore))
}

// handleKV handles single key operations.
func (h *Handler) handleKV(w http.ResponseWriter, r *http.Request) {
	// Extract key from path and URL-decode it
	rawKey := r.URL.Path[len("/kv/"):]
	if rawKey == "" {
		http.Error(w, "key required", http.StatusBadRequest)
		return
	}
	key, err := url.PathUnescape(rawKey)
	if err != nil {
		http.Error(w, "invalid key encoding", http.StatusBadRequest)
		return
	}

	// Check permissions based on method
	if h.authenticator != nil && h.authenticator.IsEnabled() {
		user := security.GetUserFromContext(r.Context())
		if user == nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		var requiredPerm security.Permission
		switch r.Method {
		case http.MethodGet:
			requiredPerm = security.PermissionRead
		case http.MethodPut, http.MethodPost:
			requiredPerm = security.PermissionWrite
		case http.MethodDelete:
			requiredPerm = security.PermissionDelete
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if err := h.authenticator.CheckPermission(user.Username, requiredPerm); err != nil {
			http.Error(w, "forbidden: "+string(requiredPerm)+" permission required", http.StatusForbidden)
			return
		}
	}

	switch r.Method {
	case http.MethodGet:
		ctx, cancel := context.WithTimeout(r.Context(), h.readTimeout)
		defer cancel()
		h.handleGet(ctx, w, key)
	case http.MethodPut, http.MethodPost:
		ctx, cancel := context.WithTimeout(r.Context(), h.writeTimeout)
		defer cancel()
		h.handlePut(ctx, w, r, key)
	case http.MethodDelete:
		ctx, cancel := context.WithTimeout(r.Context(), h.writeTimeout)
		defer cancel()
		h.handleDelete(ctx, w, key)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (h *Handler) handleGet(ctx context.Context, w http.ResponseWriter, key string) {
	value, err := h.node.Get(ctx, []byte(key))
	if err != nil {
		if err == storage.ErrKeyNotFound {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(value)
}

func (h *Handler) handlePut(ctx context.Context, w http.ResponseWriter, r *http.Request, key string) {
	value, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}

	if err := h.node.Put(ctx, []byte(key), value); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
}

func (h *Handler) handleDelete(ctx context.Context, w http.ResponseWriter, key string) {
	if err := h.node.Delete(ctx, []byte(key)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// RangeRequest represents a range query request.
type RangeRequest struct {
	Start  string `json:"start,omitempty"`  // Start key (inclusive)
	End    string `json:"end,omitempty"`    // End key (exclusive)
	Limit  int    `json:"limit,omitempty"`  // Max entries to return (0 = no limit)
	Cursor string `json:"cursor,omitempty"` // Pagination cursor (next key to start from)
}

// PrefixRequest represents a prefix scan request.
type PrefixRequest struct {
	Prefix string `json:"prefix"`           // Key prefix to match
	Limit  int    `json:"limit,omitempty"`  // Max entries to return (0 = no limit)
	Cursor string `json:"cursor,omitempty"` // Pagination cursor
}

// RangeResponse represents a range query response.
type RangeResponse struct {
	Entries    []RangeEntry `json:"entries"`
	Count      int          `json:"count"`
	HasMore    bool         `json:"has_more"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

// RangeEntry represents an entry in range query results.
type RangeEntry struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	Timestamp int64  `json:"timestamp"`
}

// KeysResponse represents a keys list response.
type KeysResponse struct {
	Keys       []string `json:"keys"`
	Count      int      `json:"count"`
	HasMore    bool     `json:"has_more"`
	NextCursor string   `json:"next_cursor,omitempty"`
}

// handleRange handles range queries.
func (h *Handler) handleRange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req RangeRequest

	if r.Method == http.MethodGet {
		// Parse from query params
		req.Start = r.URL.Query().Get("start")
		req.End = r.URL.Query().Get("end")
		req.Cursor = r.URL.Query().Get("cursor")
		if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
			if _, err := fmt.Sscanf(limitStr, "%d", &req.Limit); err != nil {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
		}
	} else {
		// Parse from JSON body
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
	}

	// Use cursor as start key if provided (for pagination)
	start := []byte(req.Start)
	if req.Cursor != "" {
		start = []byte(req.Cursor)
	}

	var end []byte
	if req.End != "" {
		end = []byte(req.End)
	}

	// Default limit to prevent unbounded scans
	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 10000 {
		limit = 10000
	}

	result, err := h.node.Range(start, end, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	resp := RangeResponse{
		Entries: make([]RangeEntry, 0, len(result.Entries)),
		Count:   result.Count,
		HasMore: result.HasMore,
	}

	if result.NextCursor != nil {
		resp.NextCursor = string(result.NextCursor)
	}

	for _, entry := range result.Entries {
		resp.Entries = append(resp.Entries, RangeEntry{
			Key:       string(entry.Key),
			Value:     string(entry.Value),
			Timestamp: entry.Timestamp,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handlePrefix handles prefix queries.
func (h *Handler) handlePrefix(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req PrefixRequest

	if r.Method == http.MethodGet {
		req.Prefix = r.URL.Query().Get("prefix")
		req.Cursor = r.URL.Query().Get("cursor")
		if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
			if _, err := fmt.Sscanf(limitStr, "%d", &req.Limit); err != nil {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
		}
	} else {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
	}

	if req.Prefix == "" {
		http.Error(w, "prefix required", http.StatusBadRequest)
		return
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 10000 {
		limit = 10000
	}

	result, err := h.node.Prefix([]byte(req.Prefix), limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	resp := RangeResponse{
		Entries: make([]RangeEntry, 0, len(result.Entries)),
		Count:   result.Count,
		HasMore: result.HasMore,
	}

	if result.NextCursor != nil {
		resp.NextCursor = string(result.NextCursor)
	}

	for _, entry := range result.Entries {
		resp.Entries = append(resp.Entries, RangeEntry{
			Key:       string(entry.Key),
			Value:     string(entry.Value),
			Timestamp: entry.Timestamp,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleKeys returns keys only (more efficient when values aren't needed).
func (h *Handler) handleKeys(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req RangeRequest

	if r.Method == http.MethodGet {
		req.Start = r.URL.Query().Get("start")
		req.End = r.URL.Query().Get("end")
		req.Cursor = r.URL.Query().Get("cursor")
		if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
			if _, err := fmt.Sscanf(limitStr, "%d", &req.Limit); err != nil {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
		}
	} else {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
	}

	start := []byte(req.Start)
	if req.Cursor != "" {
		start = []byte(req.Cursor)
	}

	var end []byte
	if req.End != "" {
		end = []byte(req.End)
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 10000 {
		limit = 10000
	}

	keys, err := h.node.Keys(start, end, limit+1) // +1 to check hasMore
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	hasMore := len(keys) > limit
	var nextCursor string
	if hasMore {
		nextCursor = string(keys[limit])
		keys = keys[:limit]
	}

	resp := KeysResponse{
		Keys:       make([]string, len(keys)),
		Count:      len(keys),
		HasMore:    hasMore,
		NextCursor: nextCursor,
	}

	for i, key := range keys {
		resp.Keys[i] = string(key)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleScan provides a unified scan interface for range and prefix queries.
func (h *Handler) handleScan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse query type
	queryType := r.URL.Query().Get("type")
	if queryType == "" {
		queryType = "range"
	}

	switch queryType {
	case "range":
		h.handleRange(w, r)
	case "prefix":
		h.handlePrefix(w, r)
	case "keys":
		h.handleKeys(w, r)
	default:
		http.Error(w, "invalid scan type: use range, prefix, or keys", http.StatusBadRequest)
	}
}

// BatchGetRequest represents a batch get request.
type BatchGetRequest struct {
	Keys []string `json:"keys"`
}

// BatchGetResponse represents a batch get response.
type BatchGetResponse struct {
	Results map[string]BatchGetResult `json:"results"`
}

// BatchGetResult represents the result of a single key in batch get.
type BatchGetResult struct {
	Value string `json:"value,omitempty"`
	Found bool   `json:"found"`
	Error string `json:"error,omitempty"`
}

// BatchPutRequest represents a batch put request.
type BatchPutRequest struct {
	Items []BatchPutItem `json:"items"`
}

// BatchPutItem represents a single item in batch put.
type BatchPutItem struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// BatchPutResponse represents a batch put response.
type BatchPutResponse struct {
	Results map[string]BatchPutResult `json:"results"`
}

// BatchPutResult represents the result of a single key in batch put.
type BatchPutResult struct {
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}

func (h *Handler) handleBatchGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req BatchGetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.readTimeout*2)
	defer cancel()

	resp := BatchGetResponse{
		Results: make(map[string]BatchGetResult),
	}

	for _, key := range req.Keys {
		value, err := h.node.Get(ctx, []byte(key))
		if err != nil {
			if err == storage.ErrKeyNotFound {
				resp.Results[key] = BatchGetResult{Found: false}
			} else {
				resp.Results[key] = BatchGetResult{Found: false, Error: err.Error()}
			}
		} else {
			resp.Results[key] = BatchGetResult{Value: string(value), Found: true}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) handleBatchPut(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req BatchPutRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.writeTimeout*2)
	defer cancel()

	resp := BatchPutResponse{
		Results: make(map[string]BatchPutResult),
	}

	for _, item := range req.Items {
		err := h.node.Put(ctx, []byte(item.Key), []byte(item.Value))
		if err != nil {
			resp.Results[item.Key] = BatchPutResult{Success: false, Error: err.Error()}
		} else {
			resp.Results[item.Key] = BatchPutResult{Success: true}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// HealthResponse represents a health check response.
type HealthResponse struct {
	Status    string `json:"status"`
	NodeID    string `json:"node_id"`
	Timestamp string `json:"timestamp"`
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	resp := HealthResponse{
		Status:    "healthy",
		NodeID:    h.node.ID(),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// ReadyResponse represents a readiness check response.
type ReadyResponse struct {
	Ready  bool   `json:"ready"`
	NodeID string `json:"node_id"`
}

func (h *Handler) handleReady(w http.ResponseWriter, r *http.Request) {
	ready := h.node.IsReady()

	resp := ReadyResponse{
		Ready:  ready,
		NodeID: h.node.ID(),
	}

	if !ready {
		w.WriteHeader(http.StatusServiceUnavailable)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := h.node.Stats()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

// MemberInfo represents cluster member information.
type MemberInfo struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

// ClusterMembersResponse represents the cluster members response.
type ClusterMembersResponse struct {
	NodeID       string       `json:"node_id"`
	AliveMembers int          `json:"alive_members"`
	RingSize     int          `json:"ring_size"`
	RingNodes    []MemberInfo `json:"ring_nodes"`
}

func (h *Handler) handleMembers(w http.ResponseWriter, r *http.Request) {
	stats := h.node.Stats()
	ringNodes := h.node.GetRingNodes()

	members := make([]MemberInfo, 0, len(ringNodes))
	for _, n := range ringNodes {
		members = append(members, MemberInfo{
			ID:      n.ID,
			Address: n.Address,
		})
	}

	resp := ClusterMembersResponse{
		NodeID:       stats.ID,
		AliveMembers: stats.AliveMembers,
		RingSize:     stats.RingSize,
		RingNodes:    members,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) handleRing(w http.ResponseWriter, r *http.Request) {
	stats := h.node.Stats()

	resp := map[string]interface{}{
		"ring_size": stats.RingSize,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// Anti-entropy handlers

func (h *Handler) handleAntiEntropyTrigger(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Trigger anti-entropy synchronization in background
	go h.node.TriggerAntiEntropy()

	resp := map[string]interface{}{
		"status":  "triggered",
		"node_id": h.node.ID(),
		"message": "Anti-entropy sync started in background",
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) handleAntiEntropyStats(w http.ResponseWriter, r *http.Request) {
	aeStats := h.node.AntiEntropyStats()
	if aeStats == nil {
		resp := map[string]interface{}{
			"enabled": false,
			"message": "Anti-entropy is disabled",
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(aeStats)
}

func (h *Handler) handleAntiEntropyRateLimit(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// Return current rate limiter stats
		rl := h.node.GetAntiEntropyRateLimiter()
		if rl == nil {
			resp := map[string]interface{}{
				"enabled": false,
				"message": "Anti-entropy rate limiting is not configured",
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(resp)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(rl.Stats())

	case http.MethodPost, http.MethodPut:
		// Update rate limiter configuration
		var req RateLimitConfigRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}

		cfg := ratelimit.AntiEntropyRateLimiterConfig{
			Enabled:            req.Enabled,
			BucketsPerSecond:   req.BucketsPerSecond,
			EntriesPerSecond:   req.EntriesPerSecond,
			BytesPerSecond:     req.BytesPerSecond,
			MaxConcurrentSyncs: req.MaxConcurrentSyncs,
		}

		// Apply defaults for zero values
		if cfg.BucketsPerSecond <= 0 {
			cfg.BucketsPerSecond = 10
		}
		if cfg.EntriesPerSecond <= 0 {
			cfg.EntriesPerSecond = 1000
		}
		if cfg.BytesPerSecond <= 0 {
			cfg.BytesPerSecond = 5 * 1024 * 1024
		}
		if cfg.MaxConcurrentSyncs <= 0 {
			cfg.MaxConcurrentSyncs = 2
		}

		h.node.SetAntiEntropyRateLimits(cfg)

		resp := map[string]interface{}{
			"success": true,
			"message": "Rate limiter configuration updated",
			"config":  cfg,
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// RateLimitConfigRequest represents rate limiting configuration.
type RateLimitConfigRequest struct {
	Enabled            bool    `json:"enabled"`
	BucketsPerSecond   float64 `json:"buckets_per_second"`
	EntriesPerSecond   float64 `json:"entries_per_second"`
	BytesPerSecond     int64   `json:"bytes_per_second"`
	MaxConcurrentSyncs int     `json:"max_concurrent_syncs"`
}

// BackupRequest represents a backup request.
type BackupRequest struct {
	OutputPath string `json:"output_path"`
	Compress   bool   `json:"compress"`
}

// RestoreRequest represents a restore request.
type RestoreRequest struct {
	InputPath string `json:"input_path"`
	DryRun    bool   `json:"dry_run"`
}

// BackupListRequest represents a backup list request.
type BackupListRequest struct {
	Directory string `json:"directory"`
}

// ValidateRequest represents a backup validation request.
type ValidateRequest struct {
	Path string `json:"path"`
}

func (h *Handler) handleBackup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req BackupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}

	if req.OutputPath == "" {
		http.Error(w, "output_path is required", http.StatusBadRequest)
		return
	}

	stats, err := h.node.Backup(req.OutputPath, req.Compress)
	if err != nil {
		http.Error(w, "backup failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (h *Handler) handleRestore(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req RestoreRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}

	if req.InputPath == "" {
		http.Error(w, "input_path is required", http.StatusBadRequest)
		return
	}

	stats, err := h.node.Restore(req.InputPath, req.DryRun)
	if err != nil {
		http.Error(w, "restore failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (h *Handler) handleBackupList(w http.ResponseWriter, r *http.Request) {
	dir := r.URL.Query().Get("directory")

	backups, err := h.node.ListBackups(dir)
	if err != nil {
		http.Error(w, "list backups failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	resp := map[string]interface{}{
		"backups": backups,
		"count":   len(backups),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (h *Handler) handleBackupValidate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var path string
	if r.Method == http.MethodGet {
		path = r.URL.Query().Get("path")
	} else {
		var req ValidateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		path = req.Path
	}

	if path == "" {
		http.Error(w, "path is required", http.StatusBadRequest)
		return
	}

	result, err := h.node.ValidateBackup(path)
	if err != nil {
		http.Error(w, "validate failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (h *Handler) handleBackupProgress(w http.ResponseWriter, r *http.Request) {
	progress := h.node.BackupProgress()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(progress)
}

// handleMetrics serves Prometheus-formatted metrics.
func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	h.metricsCollector.Handler()(w, r)
}

// Server wraps the HTTP server.
type Server struct {
	server        *http.Server
	handler       *Handler
	tlsConfig     *tls.Config
	authenticator *security.Authenticator
}

// ServerOptions configures the HTTP server.
type ServerOptions struct {
	Addr          string
	Node          *cluster.Node
	ReadTimeout   time.Duration
	WriteTimeout  time.Duration
	TLSConfig     *tls.Config
	Authenticator *security.Authenticator
	IPWhitelist   []string
}

// NewServer creates a new HTTP server (backward compatible).
func NewServer(addr string, node *cluster.Node, readTimeout, writeTimeout time.Duration) *Server {
	return NewServerWithOptions(ServerOptions{
		Addr:         addr,
		Node:         node,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
	})
}

// NewServerWithOptions creates a new HTTP server with full configuration.
func NewServerWithOptions(opts ServerOptions) *Server {
	handler := NewHandler(opts.Node, opts.ReadTimeout, opts.WriteTimeout)

	// Set authenticator for permission checks
	if opts.Authenticator != nil {
		handler.SetAuthenticator(opts.Authenticator)
	}

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	// Register auth routes if authenticator is provided
	if opts.Authenticator != nil {
		authHandler := NewAuthHandler(opts.Authenticator)
		authHandler.RegisterRoutes(mux)
	}

	// Build middleware chain (order matters: outer -> inner)
	var finalHandler http.Handler = mux

	// 1. Recovery middleware (outermost - catches panics)
	finalHandler = recoveryMiddleware(finalHandler)

	// 2. Logging middleware
	finalHandler = loggingMiddleware(finalHandler)

	// 3. Audit logging (if auth enabled)
	if opts.Authenticator != nil && opts.Authenticator.IsEnabled() {
		auditMiddleware := security.NewAuditLogMiddleware(func(entry security.AuditLogEntry) {
			log.Info("[AUDIT] %s %s %s %d %s",
				entry.Username, entry.Method, entry.Path, entry.StatusCode, entry.Duration)
		})
		finalHandler = auditMiddleware.Middleware(finalHandler)
	}

	// 4. IP Whitelist middleware (if configured)
	if len(opts.IPWhitelist) > 0 {
		ipMiddleware := security.NewIPWhitelistMiddleware(opts.IPWhitelist)
		finalHandler = ipMiddleware.Middleware(finalHandler)
	}

	// 5. Authentication middleware (if configured)
	if opts.Authenticator != nil && opts.Authenticator.IsEnabled() {
		authConfig := security.AuthConfig{
			Enabled:      true,
			APIKeyHeader: "X-API-Key",
			TokenHeader:  "Authorization",
		}
		authMiddleware := security.NewAuthMiddleware(opts.Authenticator, authConfig)

		// Configure public paths that don't require authentication
		authMiddleware.SetPublicPaths(
			"/health",
			"/ready",
			"/auth/login",
		)
		// Allow metrics endpoint without auth (typically scraped by Prometheus)
		authMiddleware.AddSkipPrefix("/metrics")

		finalHandler = authMiddleware.Middleware(finalHandler)
	}

	server := &Server{
		server: &http.Server{
			Addr:         opts.Addr,
			Handler:      finalHandler,
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  120 * time.Second,
		},
		handler:       handler,
		tlsConfig:     opts.TLSConfig,
		authenticator: opts.Authenticator,
	}

	// Apply TLS config if provided
	if opts.TLSConfig != nil {
		server.server.TLSConfig = opts.TLSConfig
	}

	return server
}

// Start starts the HTTP server.
func (s *Server) Start() error {
	if s.tlsConfig != nil {
		// TLS is configured via server.TLSConfig, use empty cert/key paths
		return s.server.ListenAndServeTLS("", "")
	}
	return s.server.ListenAndServe()
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}

// Middleware

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Wrap response writer to capture status
		wrapped := &responseWriter{ResponseWriter: w, status: http.StatusOK}

		next.ServeHTTP(wrapped, r)

		// Log request (in production, use structured logging)
		_ = time.Since(start)
		// log.Info("%s %s %d %v", r.Method, r.URL.Path, wrapped.status, duration)
	})
}

func recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}
