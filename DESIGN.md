# Prioq design notes

Prioq is a priority task queue on Redis. The goal was simple: **a task is not lost, even if a worker crashes mid-run**, and many workers can share one queue without claiming the same task twice. This page explains the decisions behind that and is honest about what is not covered.

## 1. Data model

Everything lives in Redis:

| Key | Type | Meaning | Score |
|-----|------|---------|-------|
| `queue:ready` | sorted set | tasks waiting for a worker | `priority * 10^13 + ready_ms` |
| `queue:scheduled` | sorted set | delayed tasks and retries | time to run (ms) |
| `queue:processing` | sorted set | claimed tasks | visibility deadline (ms) |
| `queue:dead` | sorted set | permanently failed tasks | time of failure |
| `task:<id>` | hash | task data, status, retries, claim token, result | none |

**Why sorted sets?** One structure gives both orderings. The score `priority * 10^13 + ready_ms` sorts by priority first, then by arrival time, so each priority is a contiguous band and tasks of equal priority stay FIFO. The first entry of a band is the task that has waited longest at that priority, which is what priority aging needs (section 9).

## 2. Why Lua scripts

A claim has two steps: take the best task off `ready`, and put it into `processing` with a deadline. With two separate Redis calls, two workers could read the same task between the steps, or a crash could leave a task in neither set (lost).

Redis runs a Lua script atomically, so each state transition is one indivisible step:

- `ENQUEUE` and `SUBMIT_ONCE`: create the task hash and its queue entry together. `SUBMIT_ONCE` also writes the idempotency key
- `CLAIM`: `ready` to `processing`, marks the task `RUNNING`, records when it became ready and stores the claim token, with priority aging applied
- `ACK`: `processing` to completed, plus the result and its expiry
- `FAIL`: `processing` to `scheduled` (retry with backoff) or `dead`, counting the retry in the same step
- `DEAD_LETTER`: straight to `dead` for errors that retrying cannot fix
- `EXTEND`: heartbeat, pushes the deadline forward
- `PROMOTE`: due tasks from `scheduled` to `ready`
- `REAP`: expired claims back to `ready` (or `dead` after the maximum retries)
- `CANCEL` and `REPLAY`: management operations

The result is no duplicate claims across workers, and a task is always in at least one queue. The scaling benchmark shows the cost is low: going from 1 to 5 workers gave a **4.83x speedup**.

## 3. Crash recovery: the visibility timeout

When a worker claims a task, the task gets a deadline (15 s) in `queue:processing`. The worker acknowledges the task when it finishes. If the worker dies, nobody acknowledges it. The **reaper** runs every 5 s, finds tasks whose deadline has passed and requeues them, increasing `retries`; after the maximum it goes to the dead-letter queue. Every container runs a reaper, which is safe because `REAP` is one atomic script.

`ACK` removes the task from `processing` and updates its hash in the same atomic step, so a crash can never leave the two out of sync: either the task is still in `processing` (and the reaper recovers it) or it is completed.

A killed worker's task is recovered 15 to 20 s after it was claimed (the timeout plus the reaper interval), which is why the crash test drains slower than an undisturbed run.

## 4. Heartbeats

A fixed deadline has a flaw: a task that legitimately runs longer than 15 s is reaped while still running and executed a second time.

Heartbeats fix this. While a task runs, its worker extends the deadline every 5 s. If the worker dies, the extensions stop and the reaper recovers the task as before. The 5 s interval against a 15 s timeout lets a worker miss two beats and still keep its claim.

`EXTEND` only acts if the task is still in `processing` and the caller holds the claim token, so a late heartbeat can never put a task back into `processing` after the reaper has already requeued it.

Verified with a 40 s `long_task`: it completed with `retries: 0`.

## 5. Claim tokens

Checking only "is the task still in `processing`" is not enough. Suppose worker A is slow, the reaper requeues its task, and worker B claims it. A's late `ack` would find the task in `processing` and complete it under B's claim.

Each claim therefore carries a unique token: the worker generates a UUID, `CLAIM` stores it on the task, and `ACK`, `FAIL`, `DEAD_LETTER` and `EXTEND` act only if the caller's token matches the stored one. A stale worker's late result is ignored, and the worker that holds the claim can still finish the task. This is the same idea as a fencing token. A test reproduces the stale-worker case (`TaskBrokerClaimTokenTest`).

This protects the task's **state**, not the handler's **side effects**: the slow worker may already have done the work (sent the email), so handlers must still be idempotent.

## 6. Delivery guarantee: at-least-once

Prioq is **at-least-once**, not exactly-once. A task can run more than once, for example if a worker finishes the work but crashes before acknowledging it, or if a slow worker's claim expires while its handler is still running. Handlers should therefore be idempotent.

I chose at-least-once on purpose: losing a task is worse than running one twice, and true exactly-once would need coordination with the systems the handlers touch.

## 7. Retries and the dead-letter queue

A failed task retries with exponential backoff plus jitter (`base * 2^(n-1)`, plus a random amount), so many failures don't retry in lockstep. After the maximum retries, or on an error that retrying cannot fix, the task goes to `queue:dead`. A task whose worker keeps crashing is dead-lettered by the reaper after the same number of attempts. The API can list dead tasks and replay one with a fresh retry budget.

## 8. Idempotent submissions

`POST /tasks` accepts an `Idempotency-Key`. `SUBMIT_ONCE` checks the key and, if it is new, writes the key (24 hour expiry), the task hash and the queue entry in one atomic step. A client that retries after a timeout gets the original task id back instead of a duplicate task, and a crash can never leave a key that points at a missing task. A test submits with one key from 20 threads at once and checks that exactly one task is created.

## 9. Priority aging

With strict priority, a steady stream of high-priority tasks starves low-priority ones. Aging fixes this: inside `CLAIM`, a waiting task counts as one level higher for every aging interval it has waited (60 s by default, never above HIGH). The best candidate is the one with the lowest effective level, and ties go to the task that has waited longest. An interval of 0 turns aging off.

Measured with `scripts/starvation.ps1` (one worker, high-priority tasks arriving at 1 per second against a 2 s task): a low-priority task waited **120.9 s without aging and 10.5 s with a 5 s interval**. The cost is that priority is no longer strict: a long-waiting low task can run before a newly arrived high one. Aging is measured from when a task became ready, so a retry restarts its wait.

## 10. Observability

Every process exports Micrometer metrics (queue sizes, completed, failed and dead-lettered counters, queue wait and task duration histograms). Prometheus scrapes the API and every worker, and a provisioned Grafana dashboard shows the result. Five alert rules (`monitoring/alerts.yml`) cover API down, no workers, a growing backlog, dead letters and high queue wait. The "no workers" rule was checked by stopping the workers and watching it fire; the others have been loaded and parsed but not triggered. There is no Alertmanager, so alerts are visible in the Prometheus UI and nothing is sent anywhere.

## 11. Durability

Redis runs with AOF enabled (`appendonly yes`, `appendfsync everysec`) and its data directory on a named Docker volume, so queued tasks survive a Redis restart. A hard crash can lose up to about one second of writes, and there is no replication, so a lost disk or host still loses the queue.

## 12. Crash-recovery test

`scripts/crash-recovery.ps1` submits 100 two-second tasks to 5 workers and kills 3 worker containers with `docker kill` (SIGKILL) at about 11, 21 and 31 s. In two runs on one machine (before and after claim tokens were added), all 100 tasks completed, none were dead-lettered and 3 recorded a retry, which fits one in-flight task per killed worker. The queue drained in 76.4 s and 75.1 s, against an ideal of 40 s, because tasks held by a killed worker wait for the visibility timeout before the reaper recovers them. Re-runs are inferred from the `retries` field, not counted per attempt.

## 13. Related work

Prioq is a small Redis-backed task queue built to study reliable delivery, not to replace a mature system. It is compared here with two established systems, BullMQ and Sidekiq. The comparison is based on their public documentation, not on benchmarks run side by side, and tiers and features change, so check their current documentation before relying on it.

| Capability | Prioq | BullMQ | Sidekiq |
|---|---|---|---|
| Priorities | Yes (with aging) | Yes | Queue-level weights |
| Delayed tasks | Yes | Yes | Yes |
| Retries with backoff | Yes | Yes | Yes |
| Crash recovery | Visibility timeout + reaper | Stalled-job checks | Paid tier (super_fetch) |
| Prometheus metrics | Yes | Yes | Via add-ons |
| Rate limiting | No | Yes | Enterprise |
| Job dependencies | No | Yes (flows) | Pro (batches) |
| Recurring jobs | No | Yes | Enterprise |
| Per-worker concurrency | No (one task per container) | Yes | Yes (threads) |
| Real-time events / UI | No (REST + Grafana) | Events | Web UI |

## 14. Known limitations

- **At-least-once delivery.** Claim tokens stop a stale worker from overwriting the result, but its handler may already have run, so side effects can happen twice. Handlers must be idempotent.
- **Priority is not strict with aging on.** A long-waiting low task can run before a newly arrived high one. The 120.9 s versus 10.5 s result is one run on one machine with a 5 s interval, so it is indicative, not a benchmark.
- **Authentication.** Requests that change tasks (`POST` and `DELETE` on `/tasks`, `POST` on `/dead`) require one shared `X-API-Key`, compared in constant time. There are no per-client keys, no rotation and no rate limiting, and the key travels in plain HTTP unless a TLS proxy sits in front. Reads, `/stats` and the actuator endpoints are open so Prometheus and Grafana work without credentials, so they should not be exposed publicly.
- **One Redis.** A single node is a single point of failure, and AOF protects against a restart, not against loss of the host or disk. The Lua scripts build `task:<id>` keys inside the script instead of receiving them in `KEYS`, so they work on a single node only (not Redis Cluster). Dead-lettered tasks are kept with no expiry and no cap.
- **Polling and concurrency.** Idle workers poll every 500 ms, and a worker container runs one task at a time. Blocking operations and per-worker concurrency would cut latency and idle load.
- **Cancellation.** Only tasks that have not started can be cancelled.
- **Alerts are not delivered.** No Alertmanager, and only one rule has been seen firing.
- **Evidence.** The speedup compares Prioq with itself on one machine with 2 s tasks. There is no head-to-head benchmark against other queues and no tiny-task throughput measurement yet, so the benchmark shows that workers scale, not the queue's maximum throughput. Failure testing covers worker kills, not Redis restarts.

## 15. Future work

A tiny-task throughput benchmark to find the queue's ceiling, blocking claims instead of polling, per-worker concurrency, rate limiting (a token bucket in one Lua script), Alertmanager, cron-style recurring tasks, task dependencies, and Redis Sentinel for failover.
