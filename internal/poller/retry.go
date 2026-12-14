package poller

import (
	"math/rand"
	"time"
)

// BackoffCalculator computes the backoff duration for a given retry attempt.
type BackoffCalculator interface {
	NextDelay(attempt int) time.Duration
}

// JitteredExponentialBackoff implements exponential backoff with randomized jitter.
type JitteredExponentialBackoff struct {
	BaseDelay time.Duration
	MaxDelay  time.Duration
	Jitter    bool
}

// NewJitteredExponentialBackoff creates a backoff calculator.
func NewJitteredExponentialBackoff(baseDelay, maxDelay time.Duration, jitter bool) *JitteredExponentialBackoff {
	if baseDelay <= 0 {
		baseDelay = time.Minute
	}
	if maxDelay <= 0 || maxDelay < baseDelay {
		maxDelay = 10 * time.Minute
	}
	return &JitteredExponentialBackoff{
		BaseDelay: baseDelay,
		MaxDelay:  maxDelay,
		Jitter:    jitter,
	}
}

// NextDelay calculates the duration to wait before retry attempt `attempt` (1-based: 1, 2, ...).
// If Jitter is true, it adds a pseudo-random jitter between [0, BaseDelay * 0.5] or scales with delay.
func (b *JitteredExponentialBackoff) NextDelay(attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}

	shift := attempt - 1
	if shift > 10 { // Cap shift to prevent integer overflow
		shift = 10
	}

	multiplier := 1 << shift
	delay := b.BaseDelay * time.Duration(multiplier)
	if delay > b.MaxDelay {
		delay = b.MaxDelay
	}

	if !b.Jitter {
		return delay
	}

	// Apply +/- 20% jitter
	jitterFactor := 0.8 + rand.Float64()*0.4 // between 0.8 and 1.2
	jittered := time.Duration(float64(delay) * jitterFactor)
	if jittered < time.Millisecond {
		jittered = time.Millisecond
	}
	return jittered
}

// CalculateJitteredDelay is a convenience function to calculate jittered delay directly.
func CalculateJitteredDelay(initialDelay time.Duration, attempt int) time.Duration {
	calc := NewJitteredExponentialBackoff(initialDelay, 30*time.Minute, true)
	return calc.NextDelay(attempt)
}
