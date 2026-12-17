// Command queueforge runs the job queue server.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/akshatgupta15/queueforge/internal/api"
	"github.com/akshatgupta15/queueforge/internal/journal"
	"github.com/akshatgupta15/queueforge/internal/queue"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	data := flag.String("data", "data/queueforge.journal", "journal file (empty = memory only)")
	fsync := flag.Bool("fsync", false, "fsync every journal write (survives power loss, slower)")
	maxAttempts := flag.Int("max-attempts", 5, "default attempts before a job is dead")
	backoffBase := flag.Duration("backoff-base", time.Second, "retry delay after the first failure")
	backoffMax := flag.Duration("backoff-max", time.Minute, "longest retry delay")
	flag.Parse()

	// Ctrl-C / SIGTERM cancels ctx and starts a graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts := queue.Options{
		MaxAttempts: *maxAttempts,
		Backoff:     queue.Backoff{Base: *backoffBase, Max: *backoffMax},
	}
	var restored []*queue.Job
	if *data != "" {
		j, jobs, err := journal.Open(*data, *fsync)
		if err != nil {
			log.Fatalf("open journal: %v", err)
		}
		defer j.Close()
		opts.Store = j
		restored = jobs
	}
	broker := queue.New(opts)
	broker.Restore(restored)
	log.Printf("restored %d jobs from %q", len(restored), *data)

	go broker.Run(ctx, 100*time.Millisecond)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           logRequests(api.New(broker)),
		ReadHeaderTimeout: 5 * time.Second,
		// Request contexts derive from ctx, so long-polling leases return
		// as soon as shutdown starts instead of holding it up.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	// ListenAndServe returns as soon as Shutdown *begins*, so main waits on
	// done to let in-flight requests finish before the journal is closed.
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		log.Print("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()

	log.Printf("queueforge listening on %s", *addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(start).Round(time.Microsecond))
	})
}
