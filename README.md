# QueueForge

![Go](https://img.shields.io/badge/Go-1.22+-00ADD8?logo=go&logoColor=white)
![Dependencies](https://img.shields.io/badge/dependencies-none-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue)

**[Project page and live visualization →](https://akshatgupta15.github.io/queueforge/)**

A small, durable job queue written in Go to learn how tools like Sidekiq,
BullMQ and SQS work under the hood. Standard library only, no external dependencies.

> This is a learning project, not production software.

## Features

- **Priorities and delayed jobs**: higher priority runs first, FIFO within a priority
- **Leases with visibility timeout**: at-least-once delivery; a crashed worker's job comes back
- **Retries with exponential backoff and jitter**
- **Dead-letter queue**: inspect jobs that failed too often and requeue them
- **Durable**: append-only journal, replayed and compacted on startup, optional fsync
- **Long polling**: idle workers wait on the server instead of busy-polling
- **Worker library**: concurrency, graceful drain on shutdown, panic recovery

## Quick start

Requires Go 1.22+.

```sh
# terminal 1: the server
go run ./cmd/queueforge

# terminal 2: a demo worker that enqueues 20 jobs and fails ~30% of attempts
go run ./cmd/qf-worker -enqueue 20 -fail-rate 0.3

# terminal 3: watch it
curl localhost:8080/stats
curl localhost:8080/queues/images/dead
```

Stop the server and start it again: unfinished jobs are restored from
`data/queueforge.journal`.

## HTTP API

| Method | Path | Body | Description |
|---|---|---|---|
| POST | `/queues/{queue}/jobs` | `payload, priority, delay_ms, max_attempts` | Enqueue a job |
| POST | `/queues/{queue}/lease` | `max, visibility_ms, wait_ms` | Lease jobs (long-polls up to `wait_ms`) |
| POST | `/jobs/{id}/ack` | `lease_token` | Mark done |
| POST | `/jobs/{id}/nack` | `lease_token, error` | Mark failed: retry or dead-letter |
| GET | `/jobs/{id}` | | Inspect a job |
| GET | `/queues/{queue}/dead` | | List dead-letter jobs |
| POST | `/jobs/{id}/requeue` | | Give a dead job new attempts |
| GET | `/stats` | | Counts per queue and totals |
| GET | `/healthz` | | 503 if the journal has failed |

```sh
curl -X POST localhost:8080/queues/email/jobs -d '{"payload":{"to":"a@example.com"},"priority":5}'
curl -X POST localhost:8080/queues/email/lease -d '{"visibility_ms":30000,"wait_ms":10000}'
curl -X POST localhost:8080/jobs/<id>/ack -d '{"lease_token":"<token>"}'
```

An ack with an expired or stale lease token returns `409 Conflict`.

## Using the Go client

```go
c := client.New("http://localhost:8080")
c.Enqueue(ctx, "email", map[string]string{"to": "a@example.com"}, client.EnqueueOptions{})

w := &client.Worker{
	Client: c, Queue: "email", Concurrency: 8,
	Handler: func(ctx context.Context, j client.Job) error {
		return sendEmail(ctx, j.Payload) // error -> retried with backoff
	},
}
w.Run(ctx) // blocks; cancel ctx to drain and stop
```

## Server flags

| Flag | Default | |
|---|---|---|
| `-addr` | `:8080` | listen address |
| `-data` | `data/queueforge.journal` | journal path, empty for memory only |
| `-fsync` | `false` | fsync each write (survives power loss) |
| `-max-attempts` | `5` | attempts before a job is dead |
| `-backoff-base` / `-backoff-max` | `1s` / `1m` | retry delay range |

## Project layout

```
cmd/queueforge     server binary
cmd/qf-worker      demo worker
internal/queue     broker: heaps, leases, retries, DLQ
internal/journal   append-only persistence
internal/api       HTTP handlers
client             Go client and worker pool
```

See [docs/architecture.md](docs/architecture.md) for how it works inside.

## Tests

```sh
go test -race ./...
```

## Limitations

A single node with one broker lock: no replication or clustering. The journal is
compacted only at startup, and the lease-expiry scan is linear in the number of
leased jobs. Each of these would make a good next step.
