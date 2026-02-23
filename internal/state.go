package circuitbreaker

// State represents the current state of the circuit breaker.
// Using iota gives us clean integer constants.
type State int

const (
	StateClosed   State = iota // 0 — normal, calls go through
	StateOpen                  // 1 — tripped, calls fail fast
	StateHalfOpen              // 2 — recovery probe phase
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF-OPEN"
	default:
		return "UNKNOWN"
	}
}
