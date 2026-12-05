# Prioq

![CI](https://github.com/bhatt89-kb/Prioq/actions/workflows/ci.yml/badge.svg)

A reliable, priority-based distributed task queue built with **Java 25, Spring Boot 4, Redis and Docker**.

Prioq gives at-least-once delivery: a task is not lost when a worker crashes mid-run. It was built to study reliable delivery, and its guarantees are backed by tests and measurements (see [Results](#results)).

![Prioq: the life of a task](docs/prioq-flowchart.png)

## Features

- **Priorities** (high, normal, low) with FIFO ordering inside each priority
- **Priority aging**: a waiting task moves up a level every interval, so low-priority tasks cannot starve
- **Atomic claim** with a Redis Lua script, so many workers share one queue with no duplicate claims
- **Claim tokens**: a worker whose claim was recovered cannot ack, fail or extend a task that another worker now holds
- **Scheduled tasks** with a delay
- **Retries with exponential backoff and jitter**
- **Dead-letter queue** with an API to list and replay failed tasks
- **Crash recovery**: a reaper requeues tasks whose worker died (visibility timeout)
- **Worker heartbeats**: long tasks keep their claim while the worker is alive
- **Idempotency keys**, so a retried request never creates a duplicate task (key and task are written atomically)
- **Cancel** tasks that have not started
- **Graceful shutdown**: a worker finishes its current task before exiting
- **API key** required for requests that change tasks
- **Metrics and alerts**: Micrometer, Prometheus, a Grafana dashboard and alert rules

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

With priority aging on, the claim script treats a waiting task as one priority level higher for every aging interval (60 s by default), never above HIGH, so low-priority tasks cannot starve. Claim, ack, fail and dead-letter each run as one Lua script, and each claim carries a unique token, so a late ack, failure or heartbeat from a worker whose claim the reaper already took is ignored, even if another worker has re-claimed the task.

## Quick start

Requires Docker.

```bash
docker compose up -d --build --scale worker=3
```

| Service | URL |
|---|---|
| API | http://localhost:8080 |
| Prometheus (metrics, alerts) | http://localhost:9090 |
| Grafana (dashboard) | http://localhost:3000 |

Requests that change tasks need the `X-API-Key` header. The default key is `dev-key-change-me`; set your own with the `PRIOQ_API_KEY` environment variable.

```bash
curl -X POST localhost:8080/tasks \
  -H "X-API-Key: dev-key-change-me" -H "Content-Type: application/json" \
  -d '{"name":"send_email","priority":"high"}'
# {"id":"<task id>","created":true}

curl localhost:8080/tasks/<task id>   # status and result
curl localhost:8080/stats             # queue sizes
```

PowerShell:

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/tasks -ContentType "application/json" `
  -Headers @{ "X-API-Key" = "dev-key-change-me" } `
  -Body '{"name":"send_email","priority":"high","delaySeconds":5}'
```

Built-in task names are `send_email` (2 s) and `generate_report` (4 s).

## API

| Method | Path | Purpose | Needs API key |
|--------|------|---------|---------------|
| POST | `/tasks` | Create a task (`name`, `priority`, `delaySeconds`, `payload`). Optional `Idempotency-Key` header | Yes |
| GET | `/tasks/{id}` | Task status (404 if unknown) | No |
| DELETE | `/tasks/{id}` | Cancel a task that has not started (409 if it has) | Yes |
| GET | `/dead` | List dead-lettered tasks | No |
| POST | `/dead/{id}/replay` | Move a dead task back to the queue with a fresh retry budget | Yes |
| GET | `/stats` | Queue sizes | No |

A missing or wrong key returns `401`. Reads and the actuator endpoints are open so Prometheus and Grafana work without credentials.

## Results

Every number below comes from a script in `scripts/` on one laptop running Docker Desktop, so treat them as indicative, not as a benchmark of production throughput.

### Scaling (`scripts/benchmark.ps1`)

50 `send_email` tasks (2 s each), measured from the first submit until all queues are empty.

| Workers | Time | Tasks/s | Speedup |
|---|---|---|---|
| 1 | 100.4 s | 0.50 | 1.00x |
| 5 | 20.8 s | 2.40 | 4.83x |

Perfect scaling would be 5x. The run includes submitting the tasks over HTTP. The benchmark compares Prioq with itself and uses long tasks, so it shows how well workers scale, not the queue's maximum throughput.

### Priority aging (`scripts/starvation.ps1`)

One low-priority task, then high-priority tasks arriving faster (1 per second) than one worker can run them (2 s each), for 60 s.

| Aging interval | Low-priority wait |
|---|---|
| off | 120.9 s |
| 5 s per level | 10.5 s |

Without aging, the low task ran only after the whole high-priority backlog had drained. With aging it ran while high-priority tasks were still arriving.

### Crash recovery (`scripts/crash-recovery.ps1`)

100 `send_email` tasks on 5 workers, with 3 workers killed by `docker kill` (SIGKILL) at about 11, 21 and 31 s: all 100 tasks completed, none were dead-lettered, and 3 recorded a retry. The queue drained in about 75 s, against an ideal of 40 s, because a killed worker's task waits for the 15 s visibility timeout before the reaper requeues it. The result was the same before and after claim tokens were added.

### Worker heartbeats

A worker extends its claim every 5 s while a task runs (visibility timeout: 15 s). A 40 s `long_task` completes with `retries: 0`, while a crashed worker stops sending heartbeats and the reaper still requeues its task.

## Monitoring

Prometheus scrapes the API and every worker replica through DNS discovery, so scaling workers needs no config change. The provisioned **Prioq** dashboard in Grafana shows queue depth, task rates, per-worker throughput, queue wait and task duration. Grafana runs with anonymous admin access for local use, so keep this stack on localhost.

![Prioq dashboard](docs/dashboard.png)

Alert rules in `monitoring/alerts.yml` cover: API down, no workers running, a growing backlog, dead-lettered tasks and high queue wait. They show on http://localhost:9090/alerts. There is no Alertmanager, so nothing sends notifications.

Metrics (Micrometer, at `/actuator/prometheus`):

- `prioq.queue.size` (tag `queue`: ready, scheduled, processing, dead)
- `prioq.tasks.completed`, `prioq.tasks.failed`, `prioq.tasks.dead_lettered` (per worker)
- `prioq.queue.wait` and `prioq.task.duration` (timers with histogram buckets)

## Tests

```bash
./mvnw test
```

29 automated tests. Broker tests run against a real Redis through Testcontainers (Docker must be running). They cover priority order, aging, idempotency (including 20 concurrent submits with one key), cancel, retry and dead-letter, replay, crash recovery, heartbeats, and stale workers being rejected by claim tokens. The API-key filter has its own tests. CI runs everything on every push.

## Known limits

- Delivery is at-least-once, so task handlers should be idempotent.
- One shared API key, one Redis node, and one task per worker container. See the limitations section in [DESIGN.md](DESIGN.md) for the full list.

## Tech stack

Java 25, Spring Boot 4, Spring Data Redis (Lettuce), Redis 7, Maven, Docker Compose, Prometheus, Grafana, JUnit 5, Testcontainers, GitHub Actions.

See [DESIGN.md](DESIGN.md) for the design decisions.
