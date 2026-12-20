# Architecture

```
 producers ──HTTP──▶ ┌──────────── queueforge ────────────┐ ◀──HTTP── workers
                     │  api      (net/http, JSON)         │   (client.Worker)
                     │    │                               │
                     │  queue.Broker   one mutex          │
                     │    ├─ ready heaps (per queue)      │
                     │    ├─ delay heap  (by RunAt)       │
                     │    ├─ leased map  (by ID)          │
                     │    └─ Store ──▶ journal (JSONL)    │
                     └────────────────────────────────────┘
```

## Job lifecycle

```
            enqueue
               │
               ▼
   ┌────▶  pending ──(RunAt reached)──▶ ready heap
   │                                        │ lease (Attempts++)
   │ backoff                                ▼
   └────────── nack / lease expired ◀─── leased ──ack──▶ deleted
                     │
       Attempts == MaxAttempts
                     ▼
                   dead ──requeue──▶ pending
```

- **Lease**: a leased job is hidden from other workers until `LeaseUntil`. The
  worker gets a random `lease_token`, and only that token can ack or nack it. If
  the lease expires, the job is retried and the old token stops working
  (409). This prevents a slow worker from acking a job someone else now owns.
- **Delivery is at-least-once.** A job can run more than once (for example, the
  worker finished but crashed before acking), so handlers should be idempotent.
- **Attempts are counted at lease time**, so a job that keeps crashing its
  workers still reaches the dead-letter queue.
- **Backoff**: `Base·2^(n-1)` capped at `Max`, with equal jitter (half fixed,
  half random) so jobs that failed together don't all retry at once.

## Scheduling

Each queue has a binary heap ordered by `(priority desc, seq asc)`. Delayed and
backing-off jobs wait in one heap ordered by `RunAt`. Before every operation,
and every 100ms from a background ticker, the broker:

1. moves expired leases back to pending (or to dead), and
2. pops due jobs from the delay heap onto their ready heaps.

## Long polling

`LeaseWait` blocks until a job is ready, the wait runs out, or the request
is cancelled. Waiters select on a shared channel that the broker closes (and
replaces) whenever a job becomes ready. Closing a channel wakes every
receiver. The waiter reads the channel *before* trying to lease, so a job
that arrives in between can't be missed.

## Persistence

The broker calls `Store.Put(job)` or `Store.Delete(id)` on every state change,
while still holding its lock, so records are written in order. The journal
appends one JSON line per change:

```
{"op":"put","job":{"id":"9f..","state":"leased","attempts":1,...}}
{"op":"del","id":"9f.."}
```

- **Recovery**: replay the file and keep the last record per ID. Leased jobs keep
  their lease, so a worker that survived the restart can still ack.
- **Torn writes**: a final line without a newline is from a crash mid-write and is
  dropped. Its write never reported success, so nothing acknowledged is lost.
- **Compaction**: on startup, live jobs are written to a temp file, which is
  fsynced and then atomically renamed over the journal.
- **fsync**: off by default (the data survives a process crash). `-fsync` also
  survives power loss, at the cost of a disk flush per write.
- **Fail-stop**: if a write fails, the broker refuses all further changes and
  `/healthz` reports 503, because memory and disk no longer agree.

## Shutdown

SIGINT or SIGTERM cancels the root context. Long-poll requests return right away
(their contexts derive from it), in-flight requests get up to 10s, and then
the journal is synced and closed. Workers stop leasing but finish the jobs they
are running and report the results.
