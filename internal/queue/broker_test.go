package queue

import (
	"context"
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

func TestExpiredLeaseIsRetried(t *testing.T) {
	b, clock := newTestBroker(t)
	mustEnqueue(t, b, EnqueueOptions{})
	first, _ := b.Lease("emails", 1, 30*time.Second)

	clock.Advance(31 * time.Second) // the worker went silent
	second, _ := b.Lease("emails", 1, 30*time.Second)
	if len(second) != 1 || second[0].Attempts != 2 {
		t.Fatalf("expected the job back on attempt 2, got %+v", second)
	}
	if err := b.Ack(first[0].ID, first[0].LeaseToken); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale worker ack: got %v, want ErrLeaseLost", err)
	}
}

func TestNackRetriesThenBuries(t *testing.T) {
	b, _ := newTestBroker(t) // MaxAttempts: 3, no backoff
	j := mustEnqueue(t, b, EnqueueOptions{})

	for attempt := 1; attempt <= 3; attempt++ {
		leased, _ := b.Lease("emails", 1, time.Minute)
		if len(leased) != 1 {
			t.Fatalf("attempt %d: job not available", attempt)
		}
		if err := b.Nack(j.ID, leased[0].LeaseToken, "smtp down"); err != nil {
			t.Fatal(err)
		}
	}
	dead := b.Dead("emails")
	if len(dead) != 1 || dead[0].LastError != "smtp down" {
		t.Fatalf("expected job in DLQ, got %+v", dead)
	}

	if err := b.Requeue(j.ID); err != nil {
		t.Fatal(err)
	}
	if leased, _ := b.Lease("emails", 1, time.Minute); len(leased) != 1 || leased[0].Attempts != 1 {
		t.Fatalf("requeued job should start fresh, got %+v", leased)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	bo := Backoff{Base: time.Second, Max: 8 * time.Second}
	for attempt, ceiling := range map[int]time.Duration{1: 1 * time.Second, 3: 4 * time.Second, 10: 8 * time.Second} {
		for range 50 {
			d := bo.Delay(attempt)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("attempt %d: delay %v outside [%v, %v]", attempt, d, ceiling/2, ceiling)
			}
		}
	}
}

func TestLeaseWaitWakesOnEnqueue(t *testing.T) {
	b := New(Options{}) // real clock: this test is about goroutines
	got := make(chan []Job)
	go func() {
		jobs, _ := b.LeaseWait(context.Background(), "emails", 1, time.Minute, 5*time.Second)
		got <- jobs
	}()

	time.Sleep(50 * time.Millisecond) // let the worker start waiting
	mustEnqueue(t, b, EnqueueOptions{})

	select {
	case jobs := <-got:
		if len(jobs) != 1 {
			t.Fatalf("want 1 job, got %d", len(jobs))
		}
	case <-time.After(time.Second):
		t.Fatal("waiting worker was not woken by the enqueue")
	}
}
