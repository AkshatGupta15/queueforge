package queue

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

// State is where a job is in its lifecycle.
//
//	pending --lease--> leased --ack--> (deleted)
//	   ^                 |
//	   +----nack/expiry--+--(attempts used up)--> dead
type State string

const (
	StatePending State = "pending" // waiting to run, now or at RunAt
	StateLeased  State = "leased"  // handed to a worker, not acked yet
	StateDead    State = "dead"    // gave up after MaxAttempts
)

// Job is one unit of work.
type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Priority    int             `json:"priority"`
	State       State           `json:"state"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	RunAt       time.Time       `json:"run_at"`
	CreatedAt   time.Time       `json:"created_at"`
	LeaseToken  string          `json:"lease_token,omitempty"`
	LeaseUntil  time.Time       `json:"lease_until"`
	LastError   string          `json:"last_error,omitempty"`

	// Seq is the enqueue order. It breaks priority ties so equal-priority
	// jobs come out FIFO.
	Seq uint64 `json:"seq"`
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return hex.EncodeToString(b)
}
