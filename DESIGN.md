# Prioq design notes

Prioq is a priority task queue on Redis. The goal was simple: **a task is never lost, even if a worker crashes mid-run**, and many workers can share one queue without running the same task twice. This page explains the decisions behind that.

## 1. Data model

Everything lives in Redis:

| Key | Type | Meaning | Score |
|-----|------|---------|-------|
| `queue:ready` | sorted set | tasks waiting for a worker | `priority * 10^13 + enqueue_ms` |
| `queue:scheduled` | sorted set | delayed tasks and retries | time to run (ms) |
| `queue:processing` | sorted set | claimed tasks | visibility deadline (ms) |
| `queue:dead` | sorted set | permanently failed tasks | time of failure |
| `task:<id>` | hash | task data, status, retries, result | none |

**Why sorted sets?** One structure gives both orderings. The score `priority * 10^13 + enqueue_ms` sorts by priority first, then by arrival time, so high-priority tasks go first and tasks of equal priority stay FIFO. The lowest score is always the next task, so a claim is a single `ZRANGE 0 0`.

## 2. Why Lua scripts

A claim has two steps: take the best task off `ready`, and put it into `processing` with a deadline. With two separate Redis calls, two workers could read the same task between the steps, or a crash could leave a task in neither set (lost).

Redis runs a Lua script atomically, so each state transition is one indivisible step:

- `CLAIM`: `ready` to `processing`, and marks the task `RUNNING` in the same step
- `FAIL`: `processing` to `scheduled` (retry with backoff) or `dead`, counting the retry in the same step. If the task is no longer in `processing` (the reaper already took it), the late failure is ignored
- `MOVE`: between queues, updating task fields
- `PROMOTE`: due tasks from `scheduled` to `ready`
- `REAP`: expired claims back to `ready` (or `dead`)
- `CANCEL`, `REPLAY`, `EXTEND`: same idea

The result is no duplicate claims across workers, and a task is always in at least one queue. The benchmark shows the cost is low: scaling from 1 to 5 workers gave a **4.7x speedup**, within about 8% of ideal.

## 3. Crash recovery: the visibility timeout

When a worker claims a task, the task gets a deadline (15 s) in `queue:processing`. The worker acknowledges the task when it finishes. If the worker dies, nobody acknowledges it. The **reaper** periodically finds tasks whose deadline has passed and requeues them, increasing `retries`; after the maximum it goes to the dead-letter queue.

I tested this by hand (`docker kill prioq-worker-2` mid-task: the task finished on another worker with `retries: 1`) and as an automated test with a 1 s timeout.

`ack()` updates the task hash **before** removing it from `processing`. If the worker crashes between the two writes, the task is still in `processing` and the reaper recovers it. Crashing in the other order could lose the task.

## 4. Heartbeats

A fixed deadline has a flaw: a task that legitimately runs longer than 15 s is reaped while still running and executed a second time.

Heartbeats fix this. While a task runs, its worker extends the deadline every 5 s. If the worker dies, the extensions stop and the reaper recovers the task as before. The 5 s interval against a 15 s timeout lets a worker miss two beats and still keep its claim.

`EXTEND` checks `ZSCORE` first, so a late heartbeat can never put a task back into `processing` after the reaper has already requeued it.

Verified with a 40 s `long_task`: it completed with `retries: 0`.

## 5. Delivery guarantee: at-least-once

Prioq is **at-least-once**, not exactly-once. A task can run more than once, for example if a worker finishes the work but crashes before acknowledging it. Handlers should therefore be idempotent.

I chose at-least-once on purpose: losing a task is worse than running one twice, and true exactly-once would need coordination with the systems the handlers touch.

## 6. Retries and the dead-letter queue

A failed task retries with exponential backoff plus jitter (`base * 2^(n-1)`, plus a random amount), so many failures don't retry in lockstep. After the maximum retries, or on an error that retrying cannot fix, the task goes to `queue:dead`. The API can list dead tasks and replay one with a fresh retry budget.

## 7. Idempotent submissions

`POST /tasks` accepts an `Idempotency-Key`. The key is stored with `SET NX` for 24 hours, so a client that retries a request after a timeout gets the original task id back instead of a duplicate task.

## 8. Known limitations

- **At-least-once delivery.** `ack()`, `fail()` and `deadLetter()` each run as one Lua step that only acts if the task is still in PROCESSING, so a late result from a worker whose task the reaper already requeued is ignored. A crash before `ack()` still means the reaper re-runs the task, so handlers should be idempotent. Claims carry no token, so if another worker has already re-claimed the task, a late ack from the first worker cannot be told apart from the second one.
- **One Redis.** A single Redis instance is a single point of failure. Sentinel or Cluster would be the next step.
- **Polling.** Workers poll every 500 ms when idle. Blocking operations or pub/sub would cut idle load and latency.
- **Benchmark scope.** Measured on one laptop with 2 s tasks. It shows the claim path scales, not real production throughput.
## Related work and limitations

Prioq is a small Redis-backed task queue built to study reliable delivery, not to replace a mature system. The closest established systems are BullMQ and Sidekiq. I did not compare against Celery.

| Capability | Prioq | BullMQ | Sidekiq |
|---|---|---|---|
| Priorities, delayed jobs, retries with backoff | Yes | Yes | Yes |
| Recovery of jobs from crashed workers | Yes (visibility timeout + reaper) | Yes (stalled-job checks) | Pro tier (super_fetch) |
| Prometheus metrics | Yes (Micrometer + Grafana) | Yes | Not checked |
| Rate limiting | No | Yes | Enterprise tier |
| Parent/child job dependencies | No | Yes (flows) | Pro tier (batches) |
| Recurring (cron) jobs | No | Yes | Enterprise tier |
| Concurrency inside one worker | No (one task per container) | Yes | Yes (threads) |
| Built-in UI and real-time events | No (REST API + Grafana) | Events | Web UI |

### Crash-recovery test

In one run on one machine, 100 two-second tasks were submitted to 5 workers and 3 worker
containers were killed with `docker kill` (SIGKILL) at about 11, 22 and 31 s. All 100
tasks completed, none were dead-lettered, and 3 recorded a retry, which fits one in-flight
task per killed worker. The queue drained in 76.4 s (about 40 s with no kills) because
tasks held by a killed worker wait for the 15 s visibility timeout before the reaper
recovers them. Delivery is at-least-once, so a recovered task can run twice and handlers
should be idempotent. Re-runs are inferred from the `retries` field, not counted per
attempt. Reproduce with `scripts/crash-recovery.ps1`.

### Known limitations

- Priority is ordered before arrival time, so a steady stream of high-priority tasks can starve low-priority ones. There is no aging.
- The 4.7x speedup compares Prioq with itself on one machine using 2 s tasks. There is no head-to-head benchmark and no latency percentiles yet.
- Failure testing covers a worker kill. Redis restarts and crashes between ack and status write are untested.

### Future work

Rate limiting (token bucket in a Lua script), queue wait-time metrics, a tiny-task throughput benchmark, and aging for low-priority tasks.
### Durability

Redis runs with AOF enabled (`appendonly yes`, default `appendfsync everysec`) and its data directory on a Docker volume, so queued tasks survive a Redis restart. A hard crash can still lose up to about one second of writes, and a single Redis node is a single point of failure.
**Durability.** Redis runs with AOF (ppendonly yes, fsync every second) on a named volume, so queued tasks survive a Redis restart. A hard crash can lose up to about one second of writes, and there is no replication, so a lost disk or host still loses the queue.

## Related work and limitations

Prioq is a small Redis-backed task queue built to study reliable delivery. It is compared here with two established systems, BullMQ and Sidekiq. The comparison is based on their public documentation, not on benchmarks run side by side.

| Capability | Prioq | BullMQ | Sidekiq |
|---|---|---|---|
| Priorities | Yes | Yes | Queue-level weights |
| Delayed tasks | Yes | Yes | Yes |
| Retries with backoff | Yes | Yes | Yes |
| Crash recovery | Visibility timeout + reaper | Stalled-job checks | Paid tier (super_fetch) |
| Prometheus metrics | Yes | Yes | Via add-ons |
| Rate limiting | No | Yes | Enterprise |
| Job dependencies | No | Yes (flows) | Pro (batches) |
| Recurring jobs | No | Yes | Enterprise |
| Per-worker concurrency | No (one task per container) | Yes | Yes (threads) |
| Real-time events / UI | No (REST + Grafana) | Events | Web UI |

### Crash-recovery test

In one run on one machine, 100 two-second tasks were submitted to 5 workers and 3 worker
containers were killed with `docker kill` (SIGKILL) at about 11, 22 and 31 s. All 100
tasks completed, none were dead-lettered, and 3 recorded a retry, which fits one in-flight
task per killed worker. The queue drained in 76.4 s (about 40 s with no kills) because
tasks held by a killed worker wait for the 15 s visibility timeout before the reaper
recovers them. Delivery is at-least-once, so a recovered task can run twice and handlers
should be idempotent. Re-runs are inferred from the `retries` field, not counted per
attempt. Reproduce with `scripts/crash-recovery.ps1`.

### Known limitations

- **At-least-once delivery.** `ack()`, `fail()` and `deadLetter()` each run as one Lua step that only acts if the task is still in PROCESSING, so a late result from a worker whose task the reaper already requeued is ignored. A crash before `ack()` still means the reaper re-runs the task, so handlers should be idempotent. Claims carry no token, so if another worker has already re-claimed the task, a late ack from the first worker cannot be told apart from the second one.
- **Priority aging trade-off.** Without aging, a low-priority task waited 120.9 s
  behind a steady stream of high-priority tasks (1 per second against a 2 s
  task, one worker, 60 s feed), and only ran once the backlog had drained. With
  aging at 5 s per level it waited 10.5 s while high-priority tasks were still
  arriving. The cost is that priority is no longer strict: a long-waiting low task
  can run before a newly arrived high one. Aging is measured from when a task
  became ready, so a retry restarts its wait. This is one run on one machine, so
  treat the numbers as indicative, not as a benchmark.
- **Authentication.** POST and DELETE on `/tasks` require one shared `X-API-Key`
  (compared in constant time). There are no per-client keys, no rotation and no
  rate limiting, and the key travels in plain HTTP unless a TLS proxy sits in
  front. Reads, `/stats` and the actuator endpoints are open so Prometheus and
  Grafana work without credentials, so they should not be exposed publicly.
- **Duplicate execution is still possible.** Each claim carries a unique token, and ack, fail,
  dead-letter and the heartbeat only act for the worker that holds it, so a slow worker whose
  claim was recovered cannot overwrite the result of the worker that re-claimed the task. The
  slow worker's handler can still have run to completion, so side effects may happen twice.
  Delivery is at-least-once and handlers must be idempotent.
- **Idempotency keys are not atomic with task creation.** `submit()` stores the key and creates
  the task in two steps, so a crash between them leaves a key that points at a missing task
  until it expires after 24 hours.
- **Redis Cluster.** The Lua scripts build `task:<id>` keys inside the script instead of
  receiving them in `KEYS`, so they work on a single node only. Dead-lettered tasks are kept
  with no expiry and no cap.
- **Durability.** AOF protects against a Redis restart, not against loss of the host or disk. There is no replication.
- **Evidence.** The 4.83x speedup (1 vs 5 workers, 50 tasks of 2 s, one laptop) comes from `scripts/benchmark.ps1` and compares Prioq with itself. There is no head-to-head benchmark against other queues yet, and the latency percentiles have not been measured under a tiny-task load.
- **Cancellation.** Only tasks that have not started can be cancelled.

### Future work

Rate limiting (a token bucket in one Lua script), a tiny-task benchmark (to find the queue's maximum throughput), cron-style recurring tasks, task dependencies, blocking claims instead of polling, and Redis Sentinel for failover.
