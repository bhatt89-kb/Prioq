# Prioq

![CI](https://github.com/bhatt89-kb/Prioq/actions/workflows/ci.yml/badge.svg)

A reliable, priority-based distributed task queue built with **Java 25, Spring Boot 4, Redis and Docker**.

Prioq gives at-least-once delivery: a task is never lost if a worker crashes mid-run.

## Features

- **Priorities** (high, normal, low) with FIFO ordering inside each priority
- **Atomic claim** with a Redis Lua script, so many workers share one queue with no duplicate runs
- **Scheduled tasks** with a delay
- **Retries with exponential backoff and jitter**
- **Dead-letter queue** with an API to list and replay failed tasks
- **Crash recovery**: a reaper requeues tasks whose worker died (visibility timeout)
- **Idempotency keys**, so a retried request never creates a duplicate task
- **Cancel** tasks that have not started
- **Graceful shutdown**: a worker finishes its current task before exiting
- **Worker heartbeats**: long tasks keep their claim while the worker is alive
- **Metrics** through Spring Boot Actuator and Micrometer

## Architecture

```text
            POST /tasks
  Client ---------------> API (Spring Boot)
                              |
                              v
                 +-------------------------+
                 |          Redis          |
                 |  queue:scheduled (zset) |--- Scheduler promotes due tasks
                 |  queue:ready     (zset) |
                 |  queue:processing(zset) |--- Reaper requeues expired claims
                 |  queue:dead      (zset) |
                 |  task:<id>       (hash) |
                 +-------------------------+
                     ^        ^        ^
                     |        |        |
                 Worker 1  Worker 2  Worker N   (atomic Lua claim)
```

Score in `queue:ready` is `priority * 10^13 + enqueue_time_ms`, which gives priority order and FIFO within a priority.
A claimed task moves to `queue:processing` with a deadline. If the worker never acknowledges it, the reaper moves it back.


### Task lifecycle

```mermaid
stateDiagram-v2
    [*] --> READY: submit
    [*] --> SCHEDULED: submit with a delay
    SCHEDULED --> READY: scheduler, when due
    READY --> PROCESSING: worker claim (atomic Lua)
    PROCESSING --> COMPLETED: worker ack
    PROCESSING --> SCHEDULED: worker fail, retry with backoff
    PROCESSING --> READY: reaper, claim expired
    PROCESSING --> DEAD: worker fail or reaper, retries exhausted
    COMPLETED --> [*]
    DEAD --> [*]
```

With priority aging on, the claim script treats a waiting task as one priority level higher for every aging interval (60 s by default), never above HIGH, so low-priority tasks cannot starve. Claim, ack, fail and dead-letter each run as one Lua script, and a late ack from a worker whose claim the reaper already took is ignored while the task is back in READY. Claims have no owner token yet, so a stale worker can still finish a task that another worker has re-claimed (see Known limitations).

## Run it

Requires Docker.

```bash
docker compose up --build --scale worker=3
```

This starts Redis, one API container (port 8080) and three workers.

## API

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/tasks` | Create a task (`name`, `priority`, `delaySeconds`, `payload`). Optional `Idempotency-Key` header |
| GET | `/tasks/{id}` | Task status (404 if unknown) |
| DELETE | `/tasks/{id}` | Cancel a task that has not started (409 if it has) |
| GET | `/dead` | List dead-lettered tasks |
| POST | `/dead/{id}/replay` | Move a dead task back to the queue with a fresh retry budget |
| GET | `/stats` | Queue sizes |

Example:

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/tasks -ContentType "application/json" `
  -Body '{"name":"send_email","priority":"high","delaySeconds":5}'
```

## Benchmark

30 `send_email` tasks (2 s each), Docker Compose on one laptop, one Redis.

| Workers | Total time | Tasks/sec | Speedup |
|---------|-----------|-----------|---------|
| 1       | 60.8 s    | 0.49      | 1.0x    |
| 3       | 21.2 s    | 1.42      | 2.9x    |
| 5       | 12.9 s    | 2.32      | 4.7x    |
- Priority aging: in a starvation test (high-priority tasks arriving faster than one worker can run them), a low-priority task waited 120.9 s without aging and 10.5 s with a 5 s aging interval (`scripts/starvation.ps1`).

Scaling is close to linear, within about 8% of ideal.

## Crash recovery

Killing a worker mid-task (`docker kill prioq-worker-2`) leaves the task in `queue:processing`.
After the 15 s visibility timeout the reaper requeues it and another worker finishes it
(`retries: 1`, `status: COMPLETED`).

## Worker heartbeats

A worker extends its claim every 5 s while a task runs (visibility timeout: 15 s). A 40 s `long_task` completes with `retries: 0`, while a crashed worker stops sending heartbeats and the reaper still requeues its task.

## Metrics

Actuator exposes Micrometer metrics at `/actuator/metrics`:

- `prioq.queue.size` (tag `queue`: ready, scheduled, processing, dead)
- `prioq.tasks.completed`, `prioq.tasks.failed`, `prioq.tasks.dead_lettered` (per worker)

## Tests

```bash
./mvnw test
```

Integration tests run against a real Redis through Testcontainers (Docker must be running). They cover priority order, idempotency, cancel, retry and dead-letter, replay, and crash recovery. CI runs them on every push.

## Known limits

- Delivery is at-least-once, so task handlers should be idempotent.

## Monitoring

`docker compose up --build -d --scale worker=3` also starts Prometheus (http://localhost:9090) and Grafana (http://localhost:3000, no login needed). Prometheus scrapes the API and every worker replica through DNS discovery, so scaling workers needs no config change. The provisioned **Prioq** dashboard shows queue depth, task rates and per-worker throughput.

![Prioq dashboard](docs/dashboard.png)

## Results

Scaling benchmark (`scripts/benchmark.ps1`): 50 tasks of 2 s each, one laptop running Docker Desktop, measured from the first submit until all queues are empty.

| Workers | Time | Tasks/s | Speedup |
|---|---|---|---|
| 1 | 100.4 s | 0.50 | 1.00x |
| 5 | 20.8 s | 2.40 | 4.83x |

Perfect scaling would be 5x. The run includes submitting the tasks over HTTP. The benchmark compares Prioq with itself and uses long tasks, so it shows how well workers scale, not the queue's maximum throughput.
## Tech stack

Java 25, Spring Boot 4, Spring Data Redis (Lettuce), Redis 7, Maven, Docker Compose, JUnit 5, Testcontainers, GitHub Actions.

See [DESIGN.md](DESIGN.md) for the design decisions.

