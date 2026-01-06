// Package circuitbreaker implements the circuit breaker pattern for preventing
// cascading failures in distributed systems.
package circuitbreaker

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

var (
	// ErrCircuitOpen indicates the circuit breaker is open
	ErrCircuitOpen = errors.New("circuit breaker is open")
	// ErrTooManyRequests indicates too many requests in half-open state
	ErrTooManyRequests = errors.New("too many requests in half-open state")
)

// State represents the circuit breaker state
type State int32

const (
	// StateClosed allows all requests through
	StateClosed State = iota
	// StateOpen blocks all requests
	StateOpen
	// StateHalfOpen allows limited requests for testing recovery
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF_OPEN"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", s)
	}
}

// Config holds circuit breaker configuration
type Config struct {
	// MaxRequests is the maximum number of requests allowed in half-open state
	MaxRequests uint32
	// Interval is the window for counting failures (zero means count all)
	Interval time.Duration
	// Timeout is how long to wait in open state before trying half-open
	Timeout time.Duration
	// HalfOpenTimeout is max time to stay in half-open before returning to open
	// Zero means no timeout (half-open can stay indefinitely)
	HalfOpenTimeout time.Duration
	// FailureThreshold is the number of failures to open the circuit
	FailureThreshold uint32
	// SuccessThreshold is the number of successes in half-open to close circuit
	SuccessThreshold uint32
	// JitterPercent adds randomness to Timeout (0-100). Helps prevent thundering herd.
	JitterPercent int
	// OnStateChange is called when state changes
	OnStateChange func(from, to State)
}

// DefaultConfig returns default circuit breaker configuration
func DefaultConfig() Config {
	return Config{
		MaxRequests:      3,               // Allow 3 test requests in half-open
		Interval:         10 * time.Second, // 10 second failure window
		Timeout:          30 * time.Second, // Wait 30 seconds before testing
		HalfOpenTimeout:  60 * time.Second, // Return to open if no progress in 60s
		FailureThreshold: 5,               // Open after 5 failures
		SuccessThreshold: 2,               // Close after 2 successes
		JitterPercent:    20,              // 20% jitter on timeout
		OnStateChange:    nil,
	}
}

// Counts holds success and failure counters
type Counts struct {
	Requests             uint32
	TotalSuccesses       uint32
	TotalFailures        uint32
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
}

func (c *Counts) clear() {
	c.Requests = 0
	// Keep TotalSuccesses and TotalFailures - they are cumulative stats
	c.ConsecutiveSuccesses = 0
	c.ConsecutiveFailures = 0
}

func (c *Counts) onRequest() {
	c.Requests++
}

func (c *Counts) onSuccess() {
	c.TotalSuccesses++
	c.ConsecutiveSuccesses++
	c.ConsecutiveFailures = 0
}

func (c *Counts) onFailure() {
	c.TotalFailures++
	c.ConsecutiveFailures++
	c.ConsecutiveSuccesses = 0
}

// CircuitBreaker prevents cascading failures by stopping requests to failing services
type CircuitBreaker struct {
	name   string
	config Config

	mu          sync.RWMutex
	state       State
	generation  uint64
	counts      Counts
	expiry      time.Time
	lastFailure time.Time
}

// NewCircuitBreaker creates a new circuit breaker
func NewCircuitBreaker(name string, config Config) *CircuitBreaker {
	cb := &CircuitBreaker{
		name:   name,
		config: config,
		state:  StateClosed,
	}

	if cb.config.Interval == 0 {
		cb.config.Interval = time.Duration(1<<63 - 1) // Max duration (no expiry)
	}

	// Initialize the expiry time for the initial CLOSED state
	if cb.config.Interval > 0 {
		cb.expiry = time.Now().Add(cb.config.Interval)
	}

	return cb
}

// Execute runs the given function if the circuit breaker allows it
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
	// Check if context is already cancelled
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	generation, err := cb.beforeRequest()
	if err != nil {
		return err
	}

	// Execute the function
	err = fn()

	// Record result
	cb.afterRequest(generation, err)

	return err
}

// Call is an alias for Execute for backward compatibility
func (cb *CircuitBreaker) Call(fn func() error) error {
	return cb.Execute(context.Background(), fn)
}

// beforeRequest checks if request is allowed and updates state
func (cb *CircuitBreaker) beforeRequest() (uint64, error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()
	state, generation := cb.currentState(now)

	switch state {
	case StateClosed:
		cb.counts.onRequest()
		return generation, nil

	case StateOpen:
		return generation, ErrCircuitOpen

	case StateHalfOpen:
		if cb.counts.Requests >= cb.config.MaxRequests {
			return generation, ErrTooManyRequests
		}
		cb.counts.onRequest()
		return generation, nil

	default:
		return generation, fmt.Errorf("unknown circuit breaker state: %v", state)
	}
}

// afterRequest records the result of a request
func (cb *CircuitBreaker) afterRequest(generation uint64, err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()
	state, currentGen := cb.currentState(now)

	// Ignore results from previous generation
	if generation != currentGen {
		return
	}

	if err != nil {
		cb.lastFailure = now
		cb.onFailure(state)
	} else {
		cb.onSuccess(state)
	}
}

// onSuccess handles a successful request
func (cb *CircuitBreaker) onSuccess(state State) {
	cb.counts.onSuccess()

	switch state {
	case StateClosed:
		// Nothing to do, stay closed

	case StateHalfOpen:
		// Check if we should close the circuit
		if cb.counts.ConsecutiveSuccesses >= cb.config.SuccessThreshold {
			cb.setState(StateClosed)
		}
	}
}

// onFailure handles a failed request
func (cb *CircuitBreaker) onFailure(state State) {
	cb.counts.onFailure()

	switch state {
	case StateClosed:
		// Check if we should open the circuit
		if cb.counts.ConsecutiveFailures >= cb.config.FailureThreshold {
			cb.setState(StateOpen)
		}

	case StateHalfOpen:
		// Any failure in half-open immediately opens circuit
		cb.setState(StateOpen)
	}
}

// currentState returns the current state, transitioning if needed
func (cb *CircuitBreaker) currentState(now time.Time) (State, uint64) {
	switch cb.state {
	case StateClosed:
		// Check if failure window expired
		if !cb.expiry.IsZero() && cb.expiry.Before(now) {
			cb.toNewGeneration(now)
		}

	case StateOpen:
		// Check if timeout expired, transition to half-open
		if cb.expiry.Before(now) {
			cb.setState(StateHalfOpen)
		}

	case StateHalfOpen:
		// Check if half-open timeout expired without progress
		if cb.config.HalfOpenTimeout > 0 && !cb.expiry.IsZero() && cb.expiry.Before(now) {
			// Return to open state if no progress
			cb.setState(StateOpen)
		}
	}

	return cb.state, cb.generation
}

// setState changes the circuit breaker state
func (cb *CircuitBreaker) setState(state State) {
	if cb.state == state {
		return
	}

	prev := cb.state
	cb.state = state

	cb.toNewGeneration(time.Now())

	// Call state change callback
	if cb.config.OnStateChange != nil {
		go cb.config.OnStateChange(prev, state)
	}
}

// toNewGeneration creates a new generation
func (cb *CircuitBreaker) toNewGeneration(now time.Time) {
	cb.generation++
	cb.counts.clear()

	var zero time.Time
	switch cb.state {
	case StateClosed:
		if cb.config.Interval == 0 {
			cb.expiry = zero
		} else {
			cb.expiry = now.Add(cb.config.Interval)
		}

	case StateOpen:
		timeout := cb.config.Timeout
		// Add jitter to prevent thundering herd
		if cb.config.JitterPercent > 0 {
			jitter := float64(timeout) * float64(cb.config.JitterPercent) / 100.0
			// Add random value between -jitter/2 and +jitter/2
			offset := time.Duration((rand.Float64() - 0.5) * jitter)
			timeout += offset
		}
		cb.expiry = now.Add(timeout)

	case StateHalfOpen:
		if cb.config.HalfOpenTimeout > 0 {
			cb.expiry = now.Add(cb.config.HalfOpenTimeout)
		} else {
			cb.expiry = zero
		}
	}
}

// State returns the current state of the circuit breaker
func (cb *CircuitBreaker) State() State {
	cb.mu.RLock()
	defer cb.mu.RUnlock()

	now := time.Now()
	state, _ := cb.currentState(now)
	return state
}

// Name returns the circuit breaker name
func (cb *CircuitBreaker) Name() string {
	return cb.name
}

// Reset resets the circuit breaker to closed state
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.state = StateClosed
	cb.toNewGeneration(time.Now())
	// Explicitly clear cumulative stats on reset
	cb.counts.TotalSuccesses = 0
	cb.counts.TotalFailures = 0
}

// Stats returns circuit breaker statistics
type Stats struct {
	Name                 string
	State                State
	Requests             uint32
	TotalSuccesses       uint32
	TotalFailures        uint32
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
	LastFailure          time.Time
	StateExpiry          time.Time
}

func (cb *CircuitBreaker) Stats() Stats {
	cb.mu.RLock()
	defer cb.mu.RUnlock()

	return Stats{
		Name:                 cb.name,
		State:                cb.state,
		Requests:             cb.counts.Requests,
		TotalSuccesses:       cb.counts.TotalSuccesses,
		TotalFailures:        cb.counts.TotalFailures,
		ConsecutiveSuccesses: cb.counts.ConsecutiveSuccesses,
		ConsecutiveFailures:  cb.counts.ConsecutiveFailures,
		LastFailure:          cb.lastFailure,
		StateExpiry:          cb.expiry,
	}
}

// Manager manages multiple circuit breakers (one per node)
type Manager struct {
	mu       sync.RWMutex
	breakers map[string]*CircuitBreaker
	config   Config
}

// NewManager creates a circuit breaker manager
func NewManager(config Config) *Manager {
	return &Manager{
		breakers: make(map[string]*CircuitBreaker),
		config:   config,
	}
}

// GetBreaker returns the circuit breaker for a node
func (m *Manager) GetBreaker(nodeID string) *CircuitBreaker {
	m.mu.RLock()
	breaker, exists := m.breakers[nodeID]
	m.mu.RUnlock()

	if exists {
		return breaker
	}

	// Create new breaker
	m.mu.Lock()
	defer m.mu.Unlock()

	// Double-check after acquiring write lock
	if breaker, exists := m.breakers[nodeID]; exists {
		return breaker
	}

	breaker = NewCircuitBreaker(nodeID, m.config)
	m.breakers[nodeID] = breaker
	return breaker
}

// AllBreakers returns all circuit breakers
func (m *Manager) AllBreakers() []*CircuitBreaker {
	m.mu.RLock()
	defer m.mu.RUnlock()

	breakers := make([]*CircuitBreaker, 0, len(m.breakers))
	for _, breaker := range m.breakers {
		breakers = append(breakers, breaker)
	}
	return breakers
}

// Reset resets all circuit breakers
func (m *Manager) Reset() {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, breaker := range m.breakers {
		breaker.Reset()
	}
}

// ManagerStats returns statistics for all circuit breakers
type ManagerStats struct {
	TotalBreakers int
	Closed        int
	Open          int
	HalfOpen      int
	Breakers      []Stats
}

func (m *Manager) Stats() ManagerStats {
	m.mu.RLock()
	defer m.mu.RUnlock()

	stats := ManagerStats{
		TotalBreakers: len(m.breakers),
		Breakers:      make([]Stats, 0, len(m.breakers)),
	}

	for _, breaker := range m.breakers {
		bStats := breaker.Stats()
		stats.Breakers = append(stats.Breakers, bStats)

		switch bStats.State {
		case StateClosed:
			stats.Closed++
		case StateOpen:
			stats.Open++
		case StateHalfOpen:
			stats.HalfOpen++
		}
	}

	return stats
}
