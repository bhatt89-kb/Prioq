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

- `CLAIM`: `ready` to `processing`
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

- **Some steps are not atomic.** `claim()` marks the task `RUNNING` in a separate call after the Lua claim, and `fail()` increments `retries` before the Lua move. A crash between the two calls can leave a status or counter slightly off. The task is never lost, because the queue moves are atomic, but a retry count can be wrong in that window.
- **One Redis.** A single Redis instance is a single point of failure. Sentinel or Cluster would be the next step.
- **Polling.** Workers poll every 500 ms when idle. Blocking operations or pub/sub would cut idle load and latency.
- **Benchmark scope.** Measured on one laptop with 2 s tasks. It shows the claim path scales, not real production throughput.