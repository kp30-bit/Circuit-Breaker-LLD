package circuitbreaker

import "time"

// Config holds all tunable parameters for the circuit breaker.
// Making these configurable is important — different services
// have different failure tolerances.
type Config struct {
	// How many consecutive failures before we OPEN the circuit
	FailureThreshold int

	// How many consecutive successes in HALF-OPEN before we CLOSE
	SuccessThreshold int

	// How long to stay OPEN before moving to HALF-OPEN
	OpenTimeout time.Duration

	// Max concurrent requests allowed through in HALF-OPEN state
	// Prevents thundering herd problem
	MaxHalfOpenRequests int

	// Optional: Name for logging/metrics identification
	Name string
}

func DefaultConfig() Config {
	return Config{
		FailureThreshold:    5,
		SuccessThreshold:    2,
		OpenTimeout:         30 * time.Second,
		MaxHalfOpenRequests: 3,
		Name:                "default",
	}
}
