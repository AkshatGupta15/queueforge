// Command qf-worker is a demo worker. It pretends to resize images, failing
// at random so you can watch retries, backoff and the dead-letter queue.
//
//	qf-worker -enqueue 20 -concurrency 4 -fail-rate 0.3
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/akshatgupta15/queueforge/client"
)

type resizeJob struct {
	Image string `json:"image"`
	Width int    `json:"width"`
}

func main() {
	server := flag.String("server", "http://localhost:8080", "QueueForge server URL")
	queue := flag.String("queue", "images", "queue to work on")
	concurrency := flag.Int("concurrency", 4, "jobs processed in parallel")
	failRate := flag.Float64("fail-rate", 0.2, "chance (0-1) that a job fails, to show retries")
	enqueue := flag.Int("enqueue", 0, "enqueue this many demo jobs before working")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c := client.New(*server)

	for i := 1; i <= *enqueue; i++ {
		job := resizeJob{Image: fmt.Sprintf("photo-%02d.jpg", i), Width: 320}
		if _, err := c.Enqueue(ctx, *queue, job, client.EnqueueOptions{Priority: i % 3}); err != nil {
			log.Fatalf("enqueue: %v", err)
		}
	}
	if *enqueue > 0 {
		log.Printf("enqueued %d jobs on %q", *enqueue, *queue)
	}

	w := &client.Worker{
		Client:      c,
		Queue:       *queue,
		Concurrency: *concurrency,
		Visibility:  10 * time.Second,
		Handler: func(ctx context.Context, j client.Job) error {
			var job resizeJob
			if err := json.Unmarshal(j.Payload, &job); err != nil {
				return err
			}
			time.Sleep(time.Duration(100+rand.IntN(400)) * time.Millisecond) // "work"
			if rand.Float64() < *failRate {
				return errors.New("resize failed: decoder error")
			}
			log.Printf("resized %s to %dpx (attempt %d)", job.Image, job.Width, j.Attempts)
			return nil
		},
	}
	log.Printf("working on %q with %d workers, Ctrl-C to stop", *queue, *concurrency)
	w.Run(ctx)
	log.Print("worker stopped")
}
