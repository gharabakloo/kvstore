// Package client provides a client library for the distributed key-value store.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

var (
	ErrKeyNotFound = errors.New("key not found")
	ErrTimeout     = errors.New("request timeout")
	ErrNodeDown    = errors.New("node is down")
)

// Client is a client for the distributed key-value store.
type Client struct {
	nodes      []string
	httpClient *http.Client
	timeout    time.Duration
	retries    int
	mu         sync.RWMutex
	nodeIndex  int
}

// Config holds client configuration.
type Config struct {
	Nodes    []string      // List of node addresses
	Timeout  time.Duration // Request timeout
	Retries  int           // Number of retries on failure
	MaxConns int           // Max connections per host
}

// DefaultConfig returns default client configuration.
func DefaultConfig(nodes ...string) Config {
	if len(nodes) == 0 {
		nodes = []string{"http://localhost:8080"}
	}
	return Config{
		Nodes:    nodes,
		Timeout:  5 * time.Second,
		Retries:  3,
		MaxConns: 100,
	}
}

// New creates a new client.
func New(cfg Config) *Client {
	transport := &http.Transport{
		MaxIdleConns:        cfg.MaxConns,
		MaxIdleConnsPerHost: cfg.MaxConns / len(cfg.Nodes),
		IdleConnTimeout:     90 * time.Second,
	}

	return &Client{
		nodes: cfg.Nodes,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   cfg.Timeout,
		},
		timeout: cfg.Timeout,
		retries: cfg.Retries,
	}
}

// Get retrieves a value by key.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	var lastErr error

	for i := 0; i <= c.retries; i++ {
		node := c.nextNode()
		url := fmt.Sprintf("%s/kv/%s", node, key)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			lastErr = err
			continue
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			if i < c.retries {
				log.Debug("[CLIENT] GET %s failed (attempt %d/%d): %v, retrying on next node", key, i+1, c.retries+1, err)
			}
			continue
		}

		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()

		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode == http.StatusNotFound {
			return nil, ErrKeyNotFound
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("unexpected status: %d", resp.StatusCode)
			if i < c.retries {
				log.Debug("[CLIENT] GET %s returned status %d (attempt %d/%d), retrying", key, resp.StatusCode, i+1, c.retries+1)
			}
			continue
		}

		return body, nil
	}

	if lastErr != nil {
		log.Warn("[CLIENT] GET %s failed after %d attempts: %v", key, c.retries+1, lastErr)
	}
	return nil, lastErr
}

// Put stores a key-value pair.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	var lastErr error

	for i := 0; i <= c.retries; i++ {
		node := c.nextNode()
		url := fmt.Sprintf("%s/kv/%s", node, key)

		req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(value))
		if err != nil {
			lastErr = err
			continue
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			if i < c.retries {
				log.Debug("[CLIENT] PUT %s failed (attempt %d/%d): %v, retrying on next node", key, i+1, c.retries+1, err)
			}
			continue
		}
		resp.Body.Close()

		if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
			return nil
		}

		lastErr = fmt.Errorf("unexpected status: %d", resp.StatusCode)
		if i < c.retries {
			log.Debug("[CLIENT] PUT %s returned status %d (attempt %d/%d), retrying", key, resp.StatusCode, i+1, c.retries+1)
		}
	}

	if lastErr != nil {
		log.Warn("[CLIENT] PUT %s failed after %d attempts: %v", key, c.retries+1, lastErr)
	}
	return lastErr
}

// Delete deletes a key.
func (c *Client) Delete(ctx context.Context, key string) error {
	var lastErr error

	for i := 0; i <= c.retries; i++ {
		node := c.nextNode()
		url := fmt.Sprintf("%s/kv/%s", node, key)

		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
		if err != nil {
			lastErr = err
			continue
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			if i < c.retries {
				log.Debug("[CLIENT] DELETE %s failed (attempt %d/%d): %v, retrying on next node", key, i+1, c.retries+1, err)
			}
			continue
		}
		resp.Body.Close()

		if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK {
			return nil
		}

		lastErr = fmt.Errorf("unexpected status: %d", resp.StatusCode)
		if i < c.retries {
			log.Debug("[CLIENT] DELETE %s returned status %d (attempt %d/%d), retrying", key, resp.StatusCode, i+1, c.retries+1)
		}
	}

	if lastErr != nil {
		log.Warn("[CLIENT] DELETE %s failed after %d attempts: %v", key, c.retries+1, lastErr)
	}
	return lastErr
}

// BatchGetResult holds the result of a batch get operation.
type BatchGetResult struct {
	Value []byte
	Found bool
	Error error
}

// BatchGet retrieves multiple keys at once.
func (c *Client) BatchGet(ctx context.Context, keys []string) (map[string]BatchGetResult, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/batch/get", node)

	reqBody := struct {
		Keys []string `json:"keys"`
	}{Keys: keys}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var response struct {
		Results map[string]struct {
			Value string `json:"value"`
			Found bool   `json:"found"`
			Error string `json:"error"`
		} `json:"results"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}

	results := make(map[string]BatchGetResult)
	for key, res := range response.Results {
		result := BatchGetResult{
			Found: res.Found,
		}
		if res.Found {
			result.Value = []byte(res.Value)
		}
		if res.Error != "" {
			result.Error = errors.New(res.Error)
		}
		results[key] = result
	}

	return results, nil
}

// BatchPutItem represents an item for batch put.
type BatchPutItem struct {
	Key   string
	Value []byte
}

// BatchPutResult holds the result of a batch put operation.
type BatchPutResult struct {
	Success bool
	Error   error
}

// BatchPut stores multiple key-value pairs at once.
func (c *Client) BatchPut(ctx context.Context, items []BatchPutItem) (map[string]BatchPutResult, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/batch/put", node)

	type reqItem struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}

	reqItems := make([]reqItem, len(items))
	for i, item := range items {
		reqItems[i] = reqItem{Key: item.Key, Value: string(item.Value)}
	}

	reqBody := struct {
		Items []reqItem `json:"items"`
	}{Items: reqItems}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var response struct {
		Results map[string]struct {
			Success bool   `json:"success"`
			Error   string `json:"error"`
		} `json:"results"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}

	results := make(map[string]BatchPutResult)
	for key, res := range response.Results {
		result := BatchPutResult{Success: res.Success}
		if res.Error != "" {
			result.Error = errors.New(res.Error)
		}
		results[key] = result
	}

	return results, nil
}

// Health checks if a node is healthy.
func (c *Client) Health(ctx context.Context) (*HealthStatus, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/health", node)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var status HealthStatus
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		return nil, err
	}

	return &status, nil
}

// HealthStatus represents the health status of a node.
type HealthStatus struct {
	Status    string `json:"status"`
	NodeID    string `json:"node_id"`
	Timestamp string `json:"timestamp"`
}

// Stats retrieves node statistics.
func (c *Client) Stats(ctx context.Context) (map[string]interface{}, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/stats", node)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var stats map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		return nil, err
	}

	return stats, nil
}

// nextNode returns the next node in round-robin fashion.
func (c *Client) nextNode() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	node := c.nodes[c.nodeIndex]
	c.nodeIndex = (c.nodeIndex + 1) % len(c.nodes)
	return node
}

// AddNode adds a node to the client's node list.
func (c *Client) AddNode(node string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes = append(c.nodes, node)
	log.Debug("[CLIENT] Added node %s (total nodes: %d)", node, len(c.nodes))
}

// RemoveNode removes a node from the client's node list.
func (c *Client) RemoveNode(node string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	newNodes := make([]string, 0, len(c.nodes)-1)
	for _, n := range c.nodes {
		if n != node {
			newNodes = append(newNodes, n)
		}
	}
	c.nodes = newNodes
	if c.nodeIndex >= len(c.nodes) {
		c.nodeIndex = 0
	}
	log.Debug("[CLIENT] Removed node %s (total nodes: %d)", node, len(c.nodes))
}

// Close closes the client.
func (c *Client) Close() {
	c.httpClient.CloseIdleConnections()
}

// RangeOptions configures range query behavior.
type RangeOptions struct {
	Start  string // Start key (inclusive)
	End    string // End key (exclusive)
	Limit  int    // Max entries to return (0 = default)
	Cursor string // Pagination cursor
}

// PrefixOptions configures prefix query behavior.
type PrefixOptions struct {
	Prefix string // Key prefix to match
	Limit  int    // Max entries to return (0 = default)
	Cursor string // Pagination cursor
}

// RangeEntry represents an entry in range query results.
type RangeEntry struct {
	Key       string
	Value     []byte
	Timestamp int64
}

// RangeResult holds the result of a range query.
type RangeResult struct {
	Entries    []RangeEntry
	Count      int
	HasMore    bool
	NextCursor string
}

// Range performs a range query.
func (c *Client) Range(ctx context.Context, opts RangeOptions) (*RangeResult, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/range?start=%s&end=%s&limit=%d&cursor=%s",
		node, opts.Start, opts.End, opts.Limit, opts.Cursor)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("range query failed: %s", string(body))
	}

	var response struct {
		Entries []struct {
			Key       string `json:"key"`
			Value     string `json:"value"`
			Timestamp int64  `json:"timestamp"`
		} `json:"entries"`
		Count      int    `json:"count"`
		HasMore    bool   `json:"has_more"`
		NextCursor string `json:"next_cursor"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}

	result := &RangeResult{
		Entries:    make([]RangeEntry, len(response.Entries)),
		Count:      response.Count,
		HasMore:    response.HasMore,
		NextCursor: response.NextCursor,
	}

	for i, entry := range response.Entries {
		result.Entries[i] = RangeEntry{
			Key:       entry.Key,
			Value:     []byte(entry.Value),
			Timestamp: entry.Timestamp,
		}
	}

	return result, nil
}

// Prefix performs a prefix query.
func (c *Client) Prefix(ctx context.Context, opts PrefixOptions) (*RangeResult, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/prefix?prefix=%s&limit=%d&cursor=%s",
		node, opts.Prefix, opts.Limit, opts.Cursor)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("prefix query failed: %s", string(body))
	}

	var response struct {
		Entries []struct {
			Key       string `json:"key"`
			Value     string `json:"value"`
			Timestamp int64  `json:"timestamp"`
		} `json:"entries"`
		Count      int    `json:"count"`
		HasMore    bool   `json:"has_more"`
		NextCursor string `json:"next_cursor"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}

	result := &RangeResult{
		Entries:    make([]RangeEntry, len(response.Entries)),
		Count:      response.Count,
		HasMore:    response.HasMore,
		NextCursor: response.NextCursor,
	}

	for i, entry := range response.Entries {
		result.Entries[i] = RangeEntry{
			Key:       entry.Key,
			Value:     []byte(entry.Value),
			Timestamp: entry.Timestamp,
		}
	}

	return result, nil
}

// Keys returns keys in a range (without values).
func (c *Client) Keys(ctx context.Context, opts RangeOptions) ([]string, error) {
	node := c.nextNode()
	url := fmt.Sprintf("%s/keys?start=%s&end=%s&limit=%d&cursor=%s",
		node, opts.Start, opts.End, opts.Limit, opts.Cursor)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("keys query failed: %s", string(body))
	}

	var response struct {
		Keys []string `json:"keys"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}

	return response.Keys, nil
}

// RangeIterator allows iterating over range query results with pagination.
type RangeIterator struct {
	client  *Client
	opts    RangeOptions
	buffer  []RangeEntry
	index   int
	hasMore bool
	cursor  string
	err     error
}

// NewRangeIterator creates a new range iterator.
func (c *Client) NewRangeIterator(ctx context.Context, opts RangeOptions) *RangeIterator {
	return &RangeIterator{
		client:  c,
		opts:    opts,
		hasMore: true,
	}
}

// Next advances to the next entry. Returns false when exhausted.
func (it *RangeIterator) Next(ctx context.Context) bool {
	// Return buffered entry if available
	if it.index < len(it.buffer) {
		return true
	}

	// No more data
	if !it.hasMore {
		return false
	}

	// Fetch next batch
	opts := it.opts
	if it.cursor != "" {
		opts.Cursor = it.cursor
	}

	result, err := it.client.Range(ctx, opts)
	if err != nil {
		it.err = err
		return false
	}

	it.buffer = result.Entries
	it.index = 0
	it.hasMore = result.HasMore
	it.cursor = result.NextCursor

	return len(it.buffer) > 0
}

// Entry returns the current entry.
func (it *RangeIterator) Entry() RangeEntry {
	if it.index < len(it.buffer) {
		entry := it.buffer[it.index]
		it.index++
		return entry
	}
	return RangeEntry{}
}

// Error returns any error encountered.
func (it *RangeIterator) Error() error {
	return it.err
}

// Pipeline allows batching multiple operations.
type Pipeline struct {
	client *Client
	ops    []pipelineOp
}

type pipelineOp struct {
	opType string
	key    string
	value  []byte
}

// NewPipeline creates a new pipeline.
func (c *Client) NewPipeline() *Pipeline {
	return &Pipeline{
		client: c,
		ops:    make([]pipelineOp, 0),
	}
}

// Get adds a get operation to the pipeline.
func (p *Pipeline) Get(key string) *Pipeline {
	p.ops = append(p.ops, pipelineOp{opType: "get", key: key})
	return p
}

// Put adds a put operation to the pipeline.
func (p *Pipeline) Put(key string, value []byte) *Pipeline {
	p.ops = append(p.ops, pipelineOp{opType: "put", key: key, value: value})
	return p
}

// Delete adds a delete operation to the pipeline.
func (p *Pipeline) Delete(key string) *Pipeline {
	p.ops = append(p.ops, pipelineOp{opType: "delete", key: key})
	return p
}

// PipelineResult holds the result of a pipeline operation.
type PipelineResult struct {
	Key     string
	Value   []byte
	Success bool
	Error   error
}

// Execute executes all operations in the pipeline.
func (p *Pipeline) Execute(ctx context.Context) []PipelineResult {
	results := make([]PipelineResult, len(p.ops))

	// Group gets for batch operation
	getKeys := make([]string, 0)
	getIndices := make(map[string]int)

	putItems := make([]BatchPutItem, 0)
	putIndices := make(map[string]int)

	for i, op := range p.ops {
		switch op.opType {
		case "get":
			getKeys = append(getKeys, op.key)
			getIndices[op.key] = i
		case "put":
			putItems = append(putItems, BatchPutItem{Key: op.key, Value: op.value})
			putIndices[op.key] = i
		case "delete":
			// Execute deletes individually
			err := p.client.Delete(ctx, op.key)
			results[i] = PipelineResult{
				Key:     op.key,
				Success: err == nil,
				Error:   err,
			}
		}
	}

	// Execute batch get
	if len(getKeys) > 0 {
		getResults, err := p.client.BatchGet(ctx, getKeys)
		if err != nil {
			for key, idx := range getIndices {
				results[idx] = PipelineResult{Key: key, Error: err}
			}
		} else {
			for key, res := range getResults {
				if idx, ok := getIndices[key]; ok {
					results[idx] = PipelineResult{
						Key:     key,
						Value:   res.Value,
						Success: res.Found,
						Error:   res.Error,
					}
				}
			}
		}
	}

	// Execute batch put
	if len(putItems) > 0 {
		putResults, err := p.client.BatchPut(ctx, putItems)
		if err != nil {
			for key, idx := range putIndices {
				results[idx] = PipelineResult{Key: key, Error: err}
			}
		} else {
			for key, res := range putResults {
				if idx, ok := putIndices[key]; ok {
					results[idx] = PipelineResult{
						Key:     key,
						Success: res.Success,
						Error:   res.Error,
					}
				}
			}
		}
	}

	return results
}
