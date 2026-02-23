package circuitbreaker

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// Sentinel errors — these are package-level errors callers can check against
// using errors.Is(). Good Go practice instead of string matching.
var (
	ErrCircuitOpen   = errors.New("circuit breaker is open")
	ErrTooManyProbes = errors.New("too many probe requests in half-open state")
)

// CircuitBreaker is the main struct.
// sync.RWMutex: allows multiple concurrent readers OR one writer.
// We use RLock for reads (getting state) and Lock for writes (changing state).
// This is better than a plain Mutex because state reads are far more frequent
// than state transitions.
type CircuitBreaker struct {
	config Config

	mu              sync.RWMutex // protects all fields below
	state           State
	failureCount    int       // consecutive failures in CLOSED state
	successCount    int       // consecutive successes in HALF-OPEN state
	halfOpenProbes  int       // currently active probes in HALF-OPEN
	lastStateChange time.Time // when we last changed state (used for timeout)
}

// New creates a new CircuitBreaker with the given config.
// Starts in CLOSED state — optimistic, we assume the dependency is healthy.
func New(config Config) *CircuitBreaker {
	return &CircuitBreaker{
		config:          config,
		state:           StateClosed,
		lastStateChange: time.Now(),
	}
}

// Execute is the main entry point. It wraps any function call.
// The caller passes in the actual operation as a closure.
// This is the "template method" pattern — we control the before/after,
// the caller controls the actual work.
//
// fallback is optional (can be nil). If provided and the circuit is open,
// we call fallback instead of returning an error. Useful for returning
// cached data, default values, etc.
func (cb *CircuitBreaker) Execute(
	operation func() error,
	fallback func(error) error,
) error {
	// Before running the operation, check if we're allowed to proceed
	if err := cb.beforeCall(); err != nil {
		// Circuit is open — use fallback if available
		if fallback != nil {
			return fallback(err)
		}
		return err
	}

	// Run the actual operation (e.g., HTTP call, DB query)
	err := operation()

	// Record the result — this may trigger a state transition
	cb.afterCall(err)

	return err
}

// beforeCall checks the current state and decides whether to allow the call.
// This is where the "fail fast" magic happens.
func (cb *CircuitBreaker) beforeCall() error {
	// First, a quick read-lock check of current state.
	// We check if we need to transition from OPEN to HALF-OPEN here.
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		// Happy path — allow the call
		return nil

	case StateOpen:
		// Check if timeout has expired and we should try HALF-OPEN
		if time.Since(cb.lastStateChange) >= cb.config.OpenTimeout {
			cb.transitionTo(StateHalfOpen)
			// Fall through to HALF-OPEN handling below
		} else {
			// Still within open timeout — fail fast
			return fmt.Errorf("%w: retry after %v",
				ErrCircuitOpen,
				cb.config.OpenTimeout-time.Since(cb.lastStateChange))
		}
		fallthrough // state is now HALF-OPEN, handle below

	case StateHalfOpen:
		// Allow limited probe requests to check if service recovered
		if cb.halfOpenProbes >= cb.config.MaxHalfOpenRequests {
			return ErrTooManyProbes
		}
		cb.halfOpenProbes++
		return nil
	}

	return nil
}

// afterCall records the outcome of an operation and triggers state transitions.
// This is called AFTER every operation that was allowed through.
func (cb *CircuitBreaker) afterCall(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		cb.onFailure()
	} else {
		cb.onSuccess()
	}
}

// onFailure handles a failed operation.
// MUST be called with cb.mu held.
func (cb *CircuitBreaker) onFailure() {
	switch cb.state {
	case StateClosed:
		cb.failureCount++
		if cb.failureCount >= cb.config.FailureThreshold {
			cb.transitionTo(StateOpen)
		}

	case StateHalfOpen:
		// Any failure in HALF-OPEN immediately re-opens the circuit.
		// We reset the timer so it waits the full timeout again.
		cb.halfOpenProbes--
		cb.transitionTo(StateOpen)
	}
}

// onSuccess handles a successful operation.
// MUST be called with cb.mu held.
func (cb *CircuitBreaker) onSuccess() {
	switch cb.state {
	case StateClosed:
		// Reset failure count on success — we want CONSECUTIVE failures.
		// This prevents a flaky service from eventually tripping the breaker
		// when it's mostly healthy. (Tradeoff: discuss with interviewer)
		cb.failureCount = 0

	case StateHalfOpen:
		cb.halfOpenProbes--
		cb.successCount++
		if cb.successCount >= cb.config.SuccessThreshold {
			cb.transitionTo(StateClosed)
		}
	}
}

// transitionTo changes state and resets associated counters.
// MUST be called with cb.mu held.
// Centralizing transitions here ensures we never forget to reset counters.
func (cb *CircuitBreaker) transitionTo(newState State) {
	if cb.state == newState {
		return
	}

	fmt.Printf("[CircuitBreaker:%s] %s → %s\n",
		cb.config.Name, cb.state, newState)

	cb.state = newState
	cb.lastStateChange = time.Now()

	// Reset counters appropriate for the new state
	switch newState {
	case StateClosed:
		cb.failureCount = 0
		cb.successCount = 0
		cb.halfOpenProbes = 0
	case StateOpen:
		cb.successCount = 0
		cb.halfOpenProbes = 0
	case StateHalfOpen:
		cb.successCount = 0
		// halfOpenProbes intentionally NOT reset here —
		// it's incremented in beforeCall and decremented in afterCall
	}
}

// State returns the current state — safe for external callers.
// Use RLock since we're only reading.
func (cb *CircuitBreaker) State() State {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

// Metrics returns a snapshot of current counters for monitoring.
func (cb *CircuitBreaker) Metrics() map[string]interface{} {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return map[string]interface{}{
		"state":          cb.state.String(),
		"failureCount":   cb.failureCount,
		"successCount":   cb.successCount,
		"halfOpenProbes": cb.halfOpenProbes,
		"stateAge":       time.Since(cb.lastStateChange).String(),
	}
}
