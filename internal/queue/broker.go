// Package queue is an in-process job broker with priorities, delayed jobs
// and leases (at-least-once delivery).
package queue

import (
	"encoding/json"
	"errors"
	"sync"
	"time"
)

var (
	ErrNotFound  = errors.New("job not found")
	ErrLeaseLost = errors.New("lease expired or token mismatch")
)

// Options configures a Broker. Zero values get sensible defaults.
type Options struct {
	MaxAttempts int              // default attempts per job (default 5)
	Now         func() time.Time // clock, swappable in tests (default time.Now)
}

// EnqueueOptions are per-job settings.
type EnqueueOptions struct {
	Priority    int           // higher runs first
	Delay       time.Duration // don't run before now+Delay
	MaxAttempts int           // 0 = broker default
}

// Broker owns every job. All state sits behind one mutex: simple and
// easy to reason about, at the cost of throughput under heavy contention.
type Broker struct {
	mu      sync.Mutex
	opts    Options
	seq     uint64
	jobs    map[string]*Job     // every live job by ID
	ready   map[string]*jobHeap // runnable jobs, one heap per queue
	delayed *jobHeap            // jobs waiting for RunAt, all queues
	leased  map[string]*Job     // jobs currently held by workers
	totals  Totals
}

// Totals are lifetime counters.
type Totals struct {
	Enqueued uint64 `json:"enqueued"`
	Done     uint64 `json:"done"`
}

func New(opts Options) *Broker {
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 5
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Broker{
		opts:    opts,
		jobs:    make(map[string]*Job),
		ready:   make(map[string]*jobHeap),
		delayed: newDelayHeap(),
		leased:  make(map[string]*Job),
	}
}

// Enqueue adds a job and returns a copy of it.
func (b *Broker) Enqueue(queue string, payload json.RawMessage, o EnqueueOptions) (Job, error) {
	if queue == "" {
		return Job{}, errors.New("queue name is required")
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.opts.Now()
	b.seq++
	j := &Job{
		ID:          randomHex(8),
		Queue:       queue,
		Payload:     payload,
		Priority:    o.Priority,
		State:       StatePending,
		MaxAttempts: o.MaxAttempts,
		RunAt:       now.Add(o.Delay),
		CreatedAt:   now,
		Seq:         b.seq,
	}
	if j.MaxAttempts <= 0 {
		j.MaxAttempts = b.opts.MaxAttempts
	}
	b.jobs[j.ID] = j
	b.schedule(j, now)
	b.totals.Enqueued++
	return *j, nil
}

// Lease hands out up to max runnable jobs from queue. Each job stays
// invisible to other workers until the lease runs out after visibility.
// The worker must Ack with the returned LeaseToken.
func (b *Broker) Lease(queue string, max int, visibility time.Duration) ([]Job, error) {
	if max <= 0 {
		max = 1
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.opts.Now()
	b.promote(now)

	var out []Job
	h := b.ready[queue]
	for h != nil && h.Len() > 0 && len(out) < max {
		j := h.pop()
		j.State = StateLeased
		j.Attempts++
		j.LeaseToken = randomHex(8)
		j.LeaseUntil = now.Add(visibility)
		b.leased[j.ID] = j
		out = append(out, *j)
	}
	return out, nil
}

// Ack marks a leased job as done and forgets it.
func (b *Broker) Ack(id, token string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, err := b.holder(id, token); err != nil {
		return err
	}
	delete(b.leased, id)
	delete(b.jobs, id)
	b.totals.Done++
	return nil
}

// Get returns a copy of a live job.
func (b *Broker) Get(id string) (Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	j, ok := b.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return *j, nil
}

// QueueStats counts the jobs of one queue by state.
type QueueStats struct {
	Ready   int `json:"ready"`
	Delayed int `json:"delayed"`
	Leased  int `json:"leased"`
	Dead    int `json:"dead"`
}

type Stats struct {
	Queues map[string]QueueStats `json:"queues"`
	Totals Totals                `json:"totals"`
}

func (b *Broker) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.promote(b.opts.Now())

	s := Stats{Queues: make(map[string]QueueStats), Totals: b.totals}
	for _, j := range b.jobs {
		qs := s.Queues[j.Queue]
		switch j.State {
		case StateLeased:
			qs.Leased++
		case StateDead:
			qs.Dead++
		default:
			if j.RunAt.After(b.opts.Now()) {
				qs.Delayed++
			} else {
				qs.Ready++
			}
		}
		s.Queues[j.Queue] = qs
	}
	return s
}

// holder returns the leased job if token still owns it.
func (b *Broker) holder(id, token string) (*Job, error) {
	j, ok := b.leased[id]
	if !ok || j.LeaseToken != token {
		if _, exists := b.jobs[id]; !exists {
			return nil, ErrNotFound
		}
		return nil, ErrLeaseLost
	}
	return j, nil
}

// schedule puts a pending job on the delay heap or its ready heap.
func (b *Broker) schedule(j *Job, now time.Time) {
	if j.RunAt.After(now) {
		b.delayed.push(j)
		return
	}
	b.readyHeap(j.Queue).push(j)
}

// promote moves delayed jobs whose time has come onto their ready heaps.
func (b *Broker) promote(now time.Time) {
	for b.delayed.Len() > 0 && !b.delayed.peek().RunAt.After(now) {
		j := b.delayed.pop()
		b.readyHeap(j.Queue).push(j)
	}
}

func (b *Broker) readyHeap(queue string) *jobHeap {
	h, ok := b.ready[queue]
	if !ok {
		h = newReadyHeap()
		b.ready[queue] = h
	}
	return h
}
