// Package queue is an in-process job broker with priorities, delayed jobs
// and leases (at-least-once delivery).
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	ErrNotFound  = errors.New("job not found")
	ErrLeaseLost = errors.New("lease expired or token mismatch")
	ErrNotDead   = errors.New("job is not in the dead-letter queue")
	ErrInvalid   = errors.New("invalid request")
)

// Store receives every job state change so it can be made durable.
// The broker calls it while holding its lock, so writes arrive in order.
type Store interface {
	Put(j *Job) error
	Delete(id string) error
}

// Options configures a Broker. Zero values get sensible defaults.
type Options struct {
	MaxAttempts int              // default attempts per job (default 5)
	Backoff     Backoff          // retry delay policy (zero = retry immediately)
	Store       Store            // durability hook (nil = memory only)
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

	// wake is closed (and replaced) whenever a job becomes runnable, which
	// wakes every goroutine blocked in LeaseWait at once.
	wake chan struct{}

	// storeErr is sticky: after one failed write the broker refuses further
	// changes, because memory and disk no longer agree.
	storeErr error
}

// Totals are lifetime counters.
type Totals struct {
	Enqueued uint64 `json:"enqueued"`
	Done     uint64 `json:"done"`
	Retried  uint64 `json:"retried"`
	Expired  uint64 `json:"expired"` // leases that ran out
	Dead     uint64 `json:"dead"`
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
		wake:    make(chan struct{}),
	}
}

// Enqueue adds a job and returns a copy of it.
func (b *Broker) Enqueue(queue string, payload json.RawMessage, o EnqueueOptions) (Job, error) {
	if queue == "" {
		return Job{}, fmt.Errorf("%w: queue name is required", ErrInvalid)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.storeErr != nil {
		return Job{}, b.storeErr
	}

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
	b.persist(j)
	return *j, b.storeErr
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

	if b.storeErr != nil {
		return nil, b.storeErr
	}
	now := b.opts.Now()
	b.tick(now)

	var out []Job
	h := b.ready[queue]
	for h != nil && h.Len() > 0 && len(out) < max {
		j := h.pop()
		j.State = StateLeased
		j.Attempts++
		j.LeaseToken = randomHex(8)
		j.LeaseUntil = now.Add(visibility)
		b.leased[j.ID] = j
		b.persist(j)
		out = append(out, *j)
	}
	return out, b.storeErr
}

// LeaseWait is Lease with long polling: if nothing is ready it blocks for up
// to wait until a job shows up, ctx is cancelled, or time runs out.
func (b *Broker) LeaseWait(ctx context.Context, queue string, max int, visibility, wait time.Duration) ([]Job, error) {
	timeout := time.NewTimer(wait)
	defer timeout.Stop()
	for {
		// Grab the channel *before* trying, so a job that arrives between
		// an empty Lease and the select still wakes us (no lost wakeup).
		b.mu.Lock()
		woken := b.wake
		b.mu.Unlock()

		jobs, err := b.Lease(queue, max, visibility)
		if err != nil || len(jobs) > 0 {
			return jobs, err
		}
		select {
		case <-woken:
		case <-timeout.C:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Run calls Tick every interval until ctx is done, so leases expire and
// delayed jobs wake long-polling workers even when nothing else happens.
func (b *Broker) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			b.Tick()
		}
	}
}

// Ack marks a leased job as done and forgets it.
func (b *Broker) Ack(id, token string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.tick(b.opts.Now())
	if _, err := b.holder(id, token); err != nil {
		return err
	}
	delete(b.leased, id)
	delete(b.jobs, id)
	b.totals.Done++
	b.forget(id)
	return b.storeErr
}

// Nack reports that a leased job failed. It is retried after a backoff
// delay, or moved to the dead-letter queue once its attempts are used up.
func (b *Broker) Nack(id, token, reason string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.opts.Now()
	b.tick(now)
	j, err := b.holder(id, token)
	if err != nil {
		return err
	}
	b.fail(j, reason, now)
	return b.storeErr
}

// Tick expires overdue leases and releases delayed jobs that are due.
// Every operation already does this lazily; call Tick on a timer so it
// also happens when there is no traffic.
func (b *Broker) Tick() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tick(b.opts.Now())
}

// Dead lists the dead-letter jobs of a queue.
func (b *Broker) Dead(queue string) []Job {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []Job
	for _, j := range b.jobs {
		if j.Queue == queue && j.State == StateDead {
			out = append(out, *j)
		}
	}
	sort.Slice(out, func(i, k int) bool { return out[i].Seq < out[k].Seq })
	return out
}

// Requeue gives a dead job a fresh set of attempts.
func (b *Broker) Requeue(id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	j, ok := b.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.State != StateDead {
		return ErrNotDead
	}
	now := b.opts.Now()
	j.State = StatePending
	j.Attempts = 0
	j.RunAt = now
	b.schedule(j, now)
	b.persist(j)
	return b.storeErr
}

// Restore loads jobs read back from a Store, e.g. after a restart. Call it
// before the broker is used. Leased jobs keep their lease: if the worker is
// still alive it can ack, otherwise the lease expires and the job is retried.
func (b *Broker) Restore(jobs []*Job) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.opts.Now()
	for _, j := range jobs {
		b.jobs[j.ID] = j
		b.seq = max(b.seq, j.Seq)
		switch j.State {
		case StatePending:
			b.schedule(j, now)
		case StateLeased:
			b.leased[j.ID] = j
		}
	}
}

// StoreErr reports the write error that stopped the broker, if any.
func (b *Broker) StoreErr() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.storeErr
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
	b.tick(b.opts.Now())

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

func (b *Broker) persist(j *Job) {
	if b.opts.Store == nil || b.storeErr != nil {
		return
	}
	if err := b.opts.Store.Put(j); err != nil {
		b.storeErr = fmt.Errorf("store write failed: %w", err)
	}
}

func (b *Broker) forget(id string) {
	if b.opts.Store == nil || b.storeErr != nil {
		return
	}
	if err := b.opts.Store.Delete(id); err != nil {
		b.storeErr = fmt.Errorf("store delete failed: %w", err)
	}
}

// fail ends a lease that did not succeed: retry later or bury it.
func (b *Broker) fail(j *Job, reason string, now time.Time) {
	delete(b.leased, j.ID)
	j.LeaseToken = ""
	j.LeaseUntil = time.Time{}
	j.LastError = reason

	if j.Attempts >= j.MaxAttempts {
		j.State = StateDead
		b.totals.Dead++
		b.persist(j)
		return
	}
	j.State = StatePending
	j.RunAt = now.Add(b.opts.Backoff.Delay(j.Attempts))
	b.schedule(j, now)
	b.totals.Retried++
	b.persist(j)
}

// tick does the time-driven work: expire leases, then release due jobs.
// A linear scan over leased jobs is fine at prototype scale; a heap ordered
// by LeaseUntil would make it O(log n).
func (b *Broker) tick(now time.Time) {
	for _, j := range b.leased {
		if now.After(j.LeaseUntil) {
			b.totals.Expired++
			b.fail(j, "lease expired", now)
		}
	}
	b.promote(now)
}

// schedule puts a pending job on the delay heap or its ready heap.
func (b *Broker) schedule(j *Job, now time.Time) {
	if j.RunAt.After(now) {
		b.delayed.push(j)
		return
	}
	b.readyHeap(j.Queue).push(j)
	b.signal()
}

// promote moves delayed jobs whose time has come onto their ready heaps.
func (b *Broker) promote(now time.Time) {
	for b.delayed.Len() > 0 && !b.delayed.peek().RunAt.After(now) {
		j := b.delayed.pop()
		b.readyHeap(j.Queue).push(j)
		b.signal()
	}
}

// signal wakes all LeaseWait callers. Closing a channel is a broadcast.
func (b *Broker) signal() {
	close(b.wake)
	b.wake = make(chan struct{})
}

func (b *Broker) readyHeap(queue string) *jobHeap {
	h, ok := b.ready[queue]
	if !ok {
		h = newReadyHeap()
		b.ready[queue] = h
	}
	return h
}
