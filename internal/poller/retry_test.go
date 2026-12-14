package poller

import (
	"testing"
	"time"
)

func TestRetryBackoffCalculations(t *testing.T) {
	baseDelay := 1 * time.Second
	maxDelay := 30 * time.Second

	calcNoJitter := NewJitteredExponentialBackoff(baseDelay, maxDelay, false)

	// Attempt 1: 1s
	d1 := calcNoJitter.NextDelay(1)
	if d1 != 1*time.Second {
		t.Errorf("attempt 1: expected 1s, got %v", d1)
	}

	// Attempt 2: 2s
	d2 := calcNoJitter.NextDelay(2)
	if d2 != 2*time.Second {
		t.Errorf("attempt 2: expected 2s, got %v", d2)
	}

	// Attempt 3: 4s
	d3 := calcNoJitter.NextDelay(3)
	if d3 != 4*time.Second {
		t.Errorf("attempt 3: expected 4s, got %v", d3)
	}

	// Attempt 4: 8s
	d4 := calcNoJitter.NextDelay(4)
	if d4 != 8*time.Second {
		t.Errorf("attempt 4: expected 8s, got %v", d4)
	}

	// High attempt: should cap at maxDelay
	d10 := calcNoJitter.NextDelay(10)
	if d10 > maxDelay {
		t.Errorf("attempt 10: expected delay <= %v, got %v", maxDelay, d10)
	}

	// With Jitter enabled
	calcJitter := NewJitteredExponentialBackoff(baseDelay, maxDelay, true)
	for i := 1; i <= 5; i++ {
		jDelay := calcJitter.NextDelay(i)
		if jDelay <= 0 {
			t.Errorf("attempt %d: jittered delay should be positive, got %v", i, jDelay)
		}
	}
}
