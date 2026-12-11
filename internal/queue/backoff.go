package queue

import (
	"math/rand/v2"
	"time"
)

// Backoff decides how long a failed job waits before its next attempt.
type Backoff struct {
	Base time.Duration // delay after the first failure
	Max  time.Duration // upper bound (0 = no bound)
}

// Delay returns the wait before retrying after `attempt` failures.
// It doubles each time (Base, 2*Base, 4*Base, ...) up to Max, then applies
// "equal jitter": half fixed, half random. The jitter keeps a burst of jobs
// that failed together from all retrying at the same instant.
func (b Backoff) Delay(attempt int) time.Duration {
	if b.Base <= 0 {
		return 0
	}
	d := b.Base
	for i := 1; i < attempt; i++ {
		if b.Max > 0 && d >= b.Max {
			break
		}
		d *= 2
	}
	if b.Max > 0 && d > b.Max {
		d = b.Max
	}
	half := d / 2
	return half + rand.N(d-half+1)
}
