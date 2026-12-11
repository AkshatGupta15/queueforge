package queue

import (
	"errors"
	"testing"
	"time"
)

// fakeClock lets tests move time forward without sleeping.
type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestBroker(t *testing.T) (*Broker, *fakeClock) {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	return New(Options{MaxAttempts: 3, Now: clock.Now}), clock
}

func mustEnqueue(t *testing.T, b *Broker, o EnqueueOptions) Job {
	t.Helper()
	j, err := b.Enqueue("emails", []byte(`{}`), o)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestLeaseOrder_PriorityThenFIFO(t *testing.T) {
	b, _ := newTestBroker(t)
	low1 := mustEnqueue(t, b, EnqueueOptions{Priority: 0})
	high := mustEnqueue(t, b, EnqueueOptions{Priority: 10})
	low2 := mustEnqueue(t, b, EnqueueOptions{Priority: 0})

	got, _ := b.Lease("emails", 3, time.Minute)
	want := []string{high.ID, low1.ID, low2.ID}
	for i := range want {
		if got[i].ID != want[i] {
			t.Fatalf("position %d: got %s, want %s", i, got[i].ID, want[i])
		}
	}
}

func TestDelayedJobIsNotLeasedEarly(t *testing.T) {
	b, clock := newTestBroker(t)
	mustEnqueue(t, b, EnqueueOptions{Delay: 10 * time.Second})

	if got, _ := b.Lease("emails", 1, time.Minute); len(got) != 0 {
		t.Fatalf("leased a delayed job too early")
	}
	clock.Advance(10 * time.Second)
	if got, _ := b.Lease("emails", 1, time.Minute); len(got) != 1 {
		t.Fatalf("delayed job was not released on time")
	}
}

func TestAckNeedsTheCurrentToken(t *testing.T) {
	b, _ := newTestBroker(t)
	mustEnqueue(t, b, EnqueueOptions{})
	leased, _ := b.Lease("emails", 1, time.Minute)
	j := leased[0]

	if err := b.Ack(j.ID, "wrong-token"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("ack with wrong token: got %v, want ErrLeaseLost", err)
	}
	if err := b.Ack(j.ID, j.LeaseToken); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if _, err := b.Get(j.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("acked job should be gone, got %v", err)
	}
}
