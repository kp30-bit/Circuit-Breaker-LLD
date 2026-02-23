package main

import (
	"errors"
	"fmt"
	"sync"
	"time"

	cb "circuit-breaker/internal"
)

func main() {
	demonstrateBasicFlow()
	demonstrateConcurrency()
	demonstrateFallback()
}

// demonstrateBasicFlow shows the state transitions in action
func demonstrateBasicFlow() {
	fmt.Println("=== Basic Flow Demo ===")

	breaker := cb.New(cb.Config{
		FailureThreshold:    3,
		SuccessThreshold:    2,
		OpenTimeout:         2 * time.Second,
		MaxHalfOpenRequests: 2,
		Name:                "payment-service",
	})

	callCount := 0
	// Simulated external call — fails first 5 times, then succeeds
	operation := func() error {
		callCount++
		if callCount <= 5 {
			return errors.New("connection refused")
		}
		return nil
	}

	// These will go through (CLOSED state) but accumulate failures
	for i := 0; i < 5; i++ {
		err := breaker.Execute(operation, nil)
		fmt.Printf("Call %d: err=%v, state=%s\n", i+1, err, breaker.State())
	}

	// This should be fast-failed (OPEN state)
	err := breaker.Execute(operation, nil)
	fmt.Printf("Call 6 (should be open): err=%v\n", err)

	// Wait for timeout to expire → HALF-OPEN
	fmt.Println("Waiting for timeout...")
	time.Sleep(3 * time.Second)

	// Now probe requests go through and succeed → CLOSED
	for i := 0; i < 3; i++ {
		err := breaker.Execute(operation, nil)
		fmt.Printf("Probe %d: err=%v, state=%s\n", i+1, err, breaker.State())
	}
}

// demonstrateConcurrency shows thread safety under load
func demonstrateConcurrency() {
	fmt.Println("\n=== Concurrency Demo ===")

	breaker := cb.New(cb.Config{
		FailureThreshold:    10,
		SuccessThreshold:    3,
		OpenTimeout:         1 * time.Second,
		MaxHalfOpenRequests: 3,
		Name:                "concurrent-test",
	})

	var wg sync.WaitGroup
	results := make([]error, 50)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = breaker.Execute(
				func() error {
					// 40% failure rate
					if idx%5 < 2 {
						return errors.New("timeout")
					}
					return nil
				},
				nil,
			)
		}(i)
	}

	wg.Wait()
	fmt.Printf("Final state: %v\n", breaker.Metrics())
}

// demonstrateFallback shows graceful degradation
func demonstrateFallback() {
	fmt.Println("\n=== Fallback Demo ===")

	breaker := cb.New(cb.Config{
		FailureThreshold:    2,
		SuccessThreshold:    1,
		OpenTimeout:         5 * time.Second,
		MaxHalfOpenRequests: 1,
		Name:                "recommendations-service",
	})

	// Trip the circuit
	for i := 0; i < 3; i++ {
		breaker.Execute(func() error {
			return errors.New("service down")
		}, nil)
	}

	// With fallback — returns cached/default data instead of error
	result := ""
	err := breaker.Execute(
		func() error {
			// This would normally call the recommendation service
			return errors.New("still down")
		},
		func(originalErr error) error {
			// Fallback: return static/cached recommendations
			result = "default_recommendations"
			fmt.Printf("Fallback triggered (original: %v), returning: %s\n",
				originalErr, result)
			return nil // We handled it gracefully
		},
	)

	fmt.Printf("Error after fallback: %v, Result: %s\n", err, result)
}

// ## STEP 4: Tradeoffs & Scaling Discussion (50–60 min)

// This is where SDE-2 interviews are actually won. Bring these up proactively.

// ### Tradeoff 1: Consecutive Failures vs. Failure Rate

// **What you implemented:** Consecutive failures — 5 failures in a row trips the circuit.

// **The problem:** A service that succeeds 1000 times, fails 5 times in a row, then succeeds again... should that trip the circuit? Probably not.

// **Better approach for high-traffic systems:** Sliding window — "if >50% of the last 100 requests failed, open the circuit." This requires a ring buffer (circular array of size N tracking success/failure). Mention you can implement this if needed.
// ```
// Ring Buffer: [S, S, F, F, S, F, F, F, F, F] → 70% failure rate → OPEN
