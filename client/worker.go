package client

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

// Handler processes one job. Returning an error nacks it (the server retries
// with backoff); returning nil acks it. Handlers should be idempotent: under
// at-least-once delivery the same job can run more than once.
type Handler func(ctx context.Context, job Job) error

// Worker runs Concurrency goroutines that each lease and process jobs.
type Worker struct {
	Client      *Client
	Queue       string
	Concurrency int           // default 1
	Visibility  time.Duration // lease length = max handler run time (default 30s)
	Handler     Handler
	Logger      *log.Logger // default log.Default()
}

// Run blocks until ctx is cancelled. Cancelling stops new leases but lets
// jobs already running finish and report their result (graceful drain).
func (w *Worker) Run(ctx context.Context) {
	if w.Concurrency <= 0 {
		w.Concurrency = 1
	}
	if w.Visibility <= 0 {
		w.Visibility = 30 * time.Second
	}
	if w.Logger == nil {
		w.Logger = log.Default()
	}

	var wg sync.WaitGroup
	for i := 0; i < w.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx)
		}()
	}
	wg.Wait()
}

func (w *Worker) loop(ctx context.Context) {
	for ctx.Err() == nil {
		jobs, err := w.Client.Lease(ctx, w.Queue, 1, w.Visibility, 20*time.Second)
		if err != nil {
			if ctx.Err() == nil {
				w.Logger.Printf("lease: %v (retrying in 1s)", err)
				sleep(ctx, time.Second)
			}
			continue
		}
		for _, job := range jobs {
			w.process(ctx, job)
		}
	}
}

func (w *Worker) process(ctx context.Context, job Job) {
	// The job gets its own context: it ignores shutdown (so it can finish)
	// but is bounded by the lease, after which another worker may own it.
	jobCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.Visibility)
	defer cancel()

	err := w.safeRun(jobCtx, job)

	reportCtx, cancelReport := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelReport()
	if err != nil {
		w.Logger.Printf("job %s attempt %d/%d failed: %v", job.ID, job.Attempts, job.MaxAttempts, err)
		err = w.Client.Nack(reportCtx, job, err.Error())
	} else {
		err = w.Client.Ack(reportCtx, job)
	}
	if err != nil {
		w.Logger.Printf("job %s: report result: %v", job.ID, err)
	}
}

// safeRun turns a panicking handler into an ordinary failure.
func (w *Worker) safeRun(ctx context.Context, job Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return w.Handler(ctx, job)
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
