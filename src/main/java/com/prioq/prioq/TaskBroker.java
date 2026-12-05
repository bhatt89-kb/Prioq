package com.prioq.prioq;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class TaskBroker {

    // Redis keys
    public static final String READY = "queue:ready";           // tasks waiting for a worker
    public static final String SCHEDULED = "queue:scheduled";   // delayed tasks + retries, score = run time (ms)
    public static final String PROCESSING = "queue:processing"; // claimed tasks, score = deadline (ms)
    public static final String DEAD = "queue:dead";             // dead-letter queue: permanently failed

    // Payload entries are stored in the task hash with this prefix
    private static final String PAYLOAD_PREFIX = "p:";

    // Hash field that holds the token of the current claim (see claim())
    public static final String CLAIM_TOKEN_FIELD = "claim_token";

    // score = priority * SPAN + enqueue time in ms  ->  FIFO inside each priority
    private static final long PRIORITY_SPAN = 10_000_000_000_000L;

    /** Result of submit(): the task id, and whether a new task was created. */
    public record Submission(String id, boolean created) {}

    // Create the task hash and add it to a queue (ARGV: score, id, field, value, ...)
    private static final DefaultRedisScript<Long> ENQUEUE = new DefaultRedisScript<>("""
            redis.call('HSET', KEYS[1], unpack(ARGV, 3))
            redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
            return 1
            """, Long.class);

    // Atomically claim the best task from READY: move it to PROCESSING with a deadline,
    // mark it RUNNING, record when it became ready (for queue-wait metrics) and store the
    // claim token, so that only the worker that holds this claim can finish the task.
    // READY score = priority * span + ready time, so each priority is a contiguous band and
    // the first entry of a band is the task that has waited longest at that priority.
    // Priority aging: a task moves up one level per aging_ms of waiting (never above HIGH).
    // The best task has the lowest effective level; ties go to the longer-waiting task, so a
    // low task cannot be starved forever. aging_ms = 0 turns aging off (strict priority).
    // KEYS: ready, processing   ARGV: deadline_ms, now_ms, span, aging_ms, claim_token
    private static final DefaultRedisScript<String> CLAIM = new DefaultRedisScript<>("""
            local span = tonumber(ARGV[3])
            local now = tonumber(ARGV[2])
            local aging = tonumber(ARGV[4])
            local best_id, best_eff, best_ready
            for base = 1, 3 do
              local lo = string.format('%.0f', base * span)
              local hi = '(' .. string.format('%.0f', (base + 1) * span)
              local r = redis.call('ZRANGEBYSCORE', KEYS[1], lo, hi, 'WITHSCORES', 'LIMIT', 0, 1)
              if #r > 0 then
                local ready_at = tonumber(r[2]) - base * span
                local eff = base
                if aging > 0 then
                  eff = math.max(1, base - math.floor(math.max(0, now - ready_at) / aging))
                end
                if best_id == nil or eff < best_eff or (eff == best_eff and ready_at < best_ready) then
                  best_id, best_eff, best_ready = r[1], eff, ready_at
                end
              end
            end
            if best_id == nil then return nil end
            redis.call('ZREM', KEYS[1], best_id)
            redis.call('ZADD', KEYS[2], ARGV[1], best_id)
            redis.call('HSET', 'task:' .. best_id, 'status', 'RUNNING', 'started_at', ARGV[2],
                       'ready_at', string.format('%.0f', best_ready), 'claim_token', ARGV[5])
            return best_id
            """, String.class);

    // ack(): finish a task, but only if the caller still holds the claim: the claim token must
    // match and the task must still be in PROCESSING. Otherwise the reaper took it (and maybe
    // another worker re-claimed it) and this late result is ignored.
    // KEYS: processing, task hash   ARGV: id, result, now_ms, ttl_seconds, claim_token
    // returns 1 = completed, 0 = ignored
    private static final DefaultRedisScript<Long> ACK = new DefaultRedisScript<>("""
            if redis.call('HGET', KEYS[2], 'claim_token') ~= ARGV[5] then return 0 end
            if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
            redis.call('HSET', KEYS[2], 'status', 'COMPLETED', 'result', ARGV[2], 'finished_at', ARGV[3])
            redis.call('EXPIRE', KEYS[2], ARGV[4])
            return 1
            """, Long.class);

    // fail(): retry with backoff or dead-letter, decided and applied in one step.
    // Only acts if the caller still holds the claim (token matches and the task is in
    // PROCESSING); otherwise this late failure is ignored.
    // KEYS: processing, scheduled, dead
    // ARGV: id, now_ms, max_retries, base_delay_ms, jitter_ms, error, claim_token
    // returns 1 = retry scheduled, 2 = dead-lettered, 0 = ignored
    private static final DefaultRedisScript<Long> FAIL = new DefaultRedisScript<>("""
            local key = 'task:' .. ARGV[1]
            if redis.call('HGET', key, 'claim_token') ~= ARGV[7] then return 0 end
            if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
            local retries = redis.call('HINCRBY', key, 'retries', 1)
            if retries < tonumber(ARGV[3]) then
              local delay = tonumber(ARGV[4]) * 2 ^ (retries - 1) + tonumber(ARGV[5])
              local run_at = string.format('%.0f', tonumber(ARGV[2]) + delay)
              redis.call('ZADD', KEYS[2], run_at, ARGV[1])
              redis.call('HSET', key, 'status', 'RETRYING', 'error', ARGV[6], 'next_run_at', run_at)
              return 1
            end
            redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1])
            redis.call('HSET', key, 'status', 'FAILED', 'error', ARGV[6], 'finished_at', ARGV[2])
            return 2
            """, Long.class);

    // deadLetter(): permanent failure, straight to DEAD, only if the caller still holds the claim.
    // KEYS: processing, dead, task hash   ARGV: id, now_ms, error, claim_token
    // returns 1 = dead-lettered, 0 = ignored
    private static final DefaultRedisScript<Long> DEAD_LETTER = new DefaultRedisScript<>("""
            if redis.call('HGET', KEYS[3], 'claim_token') ~= ARGV[4] then return 0 end
            if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
            redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
            redis.call('HSET', KEYS[3], 'status', 'FAILED', 'error', ARGV[3], 'finished_at', ARGV[2])
            return 1
            """, Long.class);

    // Scheduler: move due tasks from SCHEDULED to READY (keeping their priority)
    // KEYS: scheduled, ready   ARGV: now_ms, span
    private static final DefaultRedisScript<Long> PROMOTE = new DefaultRedisScript<>("""
            local due = redis.call('ZRANGEBYSCORE', KEYS[1], 0, ARGV[1], 'LIMIT', 0, 100)
            for _, id in ipairs(due) do
              local key = 'task:' .. id
              redis.call('ZREM', KEYS[1], id)
              local p = redis.call('HGET', key, 'priority')
              local base = 2
              if p == 'high' then base = 1 elseif p == 'low' then base = 3 end
              local score = string.format('%.0f', base * tonumber(ARGV[2]) + tonumber(ARGV[1]))
              redis.call('ZADD', KEYS[2], score, id)
              redis.call('HSET', key, 'status', 'PENDING')
            end
            return #due
            """, Long.class);

    // Reaper: recover tasks whose worker never finished them (deadline passed)
    // KEYS: processing, ready, dead   ARGV: now_ms, max_retries, span
    // returns {expired tasks handled, how many of them were dead-lettered}
    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> REAP = new DefaultRedisScript<>("""
            local expired = redis.call('ZRANGEBYSCORE', KEYS[1], 0, ARGV[1], 'LIMIT', 0, 100)
            local dead = 0
            for _, id in ipairs(expired) do
              local key = 'task:' .. id
              redis.call('ZREM', KEYS[1], id)
              local retries = redis.call('HINCRBY', key, 'retries', 1)
              if retries >= tonumber(ARGV[2]) then
                redis.call('ZADD', KEYS[3], ARGV[1], id)
                redis.call('HSET', key, 'status', 'FAILED', 'error', 'worker crashed or timed out')
                dead = dead + 1
              else
                local p = redis.call('HGET', key, 'priority')
                local base = 2
                if p == 'high' then base = 1 elseif p == 'low' then base = 3 end
                local score = string.format('%.0f', base * tonumber(ARGV[3]) + tonumber(ARGV[1]))
                redis.call('ZADD', KEYS[2], score, id)
                redis.call('HSET', key, 'status', 'PENDING', 'error', 'worker crashed or timed out, requeued')
              end
            end
            return {#expired, dead}
            """, List.class);

    // Cancel a task that has not started yet (waiting in READY or SCHEDULED)
    // KEYS: ready, scheduled, task hash   ARGV: id, now_ms     returns 1 if cancelled
    private static final DefaultRedisScript<Long> CANCEL = new DefaultRedisScript<>("""
            local r = redis.call('ZREM', KEYS[1], ARGV[1])
            if r == 0 then r = redis.call('ZREM', KEYS[2], ARGV[1]) end
            if r == 1 then
              redis.call('HSET', KEYS[3], 'status', 'CANCELLED', 'finished_at', ARGV[2])
            end
            return r
            """, Long.class);

    // Move a dead-lettered task back to READY with a fresh retry budget
    // KEYS: dead, ready, task hash   ARGV: id, score     returns 1 if replayed
    private static final DefaultRedisScript<Long> REPLAY = new DefaultRedisScript<>("""
            local r = redis.call('ZREM', KEYS[1], ARGV[1])
            if r == 0 then return 0 end
            redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
            redis.call('HSET', KEYS[3], 'status', 'PENDING', 'retries', '0')
            redis.call('HDEL', KEYS[3], 'error', 'finished_at', 'next_run_at')
            return 1
            """, Long.class);

    // Heartbeat: push the deadline forward, but only if the caller still holds the claim
    // (token matches and the task is in PROCESSING)
    // KEYS: processing, task hash   ARGV: id, new_deadline_ms, claim_token     returns 1 if extended
    private static final DefaultRedisScript<Long> EXTEND = new DefaultRedisScript<>("""
            if redis.call('HGET', KEYS[2], 'claim_token') ~= ARGV[3] then return 0 end
            if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
              redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
              return 1
            end
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;
    private final long visibilityTimeoutSec;
    private final long resultTtlSec;
    private final int maxRetries;
    private final long retryBaseDelayMs;
    private final long agingIntervalSec;

    public TaskBroker(StringRedisTemplate redis,
                      @Value("${prioq.visibility-timeout-seconds:15}") long visibilityTimeoutSec,
                      @Value("${prioq.result-ttl-seconds:86400}") long resultTtlSec,
                      @Value("${prioq.max-retries:3}") int maxRetries,
                      @Value("${prioq.retry.base-delay-ms:2000}") long retryBaseDelayMs,
                      @Value("${prioq.aging.interval-seconds:60}") long agingIntervalSec) {
        this.redis = redis;
        this.visibilityTimeoutSec = visibilityTimeoutSec;
        this.resultTtlSec = resultTtlSec;
        this.maxRetries = maxRetries;
        this.retryBaseDelayMs = retryBaseDelayMs;
        this.agingIntervalSec = agingIntervalSec;
    }

    public static String taskKey(String id) {
        return "task:" + id;
    }

    /** Pulls the payload entries (stored as "p:<key>") out of a task hash. */
    public static Map<String, String> payloadOf(Map<String, String> task) {
        Map<String, String> payload = new LinkedHashMap<>();
        task.forEach((k, v) -> {
            if (k.startsWith(PAYLOAD_PREFIX)) {
                payload.put(k.substring(PAYLOAD_PREFIX.length()), v);
            }
        });
        return payload;
    }

    // ---------- creating tasks ----------

    /**
     * Creates a task. With delaySeconds > 0 it waits in SCHEDULED, otherwise it is ready at once.
     * If idempotencyKey was already used in the last 24h, no new task is created and the
     * original task id is returned (created = false).
     */
    public Submission submit(String name, Priority priority, long delaySeconds,
                             Map<String, String> payload, String idempotencyKey) {
        String id = UUID.randomUUID().toString();

        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            String idemKey = "idem:" + idempotencyKey;
            Boolean first = redis.opsForValue().setIfAbsent(idemKey, id, Duration.ofHours(24));
            if (!Boolean.TRUE.equals(first)) {
                String existing = redis.opsForValue().get(idemKey);
                if (existing != null) {
                    return new Submission(existing, false);
                }
            }
        }

        long now = System.currentTimeMillis();
        if (delaySeconds > 0) {
            create(id, name, priority, SCHEDULED, now + delaySeconds * 1000, "SCHEDULED", payload);
        } else {
            create(id, name, priority, READY, priority.base * PRIORITY_SPAN + now, "PENDING", payload);
        }
        return new Submission(id, true);
    }

    /** Task is ready to run immediately. */
    public String enqueue(String name, Priority priority) {
        return submit(name, priority, 0, null, null).id();
    }

    /** Task becomes ready after delaySeconds (the Scheduler moves it to READY). */
    public String schedule(String name, Priority priority, long delaySeconds) {
        return submit(name, priority, delaySeconds, null, null).id();
    }

    private void create(String id, String name, Priority priority, String queue, long score,
                        String status, Map<String, String> payload) {
        List<Object> args = new ArrayList<>(List.of(
                String.valueOf(score), id,
                "task", name,
                "priority", priority.label(),
                "status", status,
                "retries", "0",
                "created_at", String.valueOf(System.currentTimeMillis())));
        if (payload != null) {
            payload.forEach((k, v) -> {
                args.add(PAYLOAD_PREFIX + k);
                args.add(v == null ? "" : v);
            });
        }
        redis.execute(ENQUEUE, List.of(taskKey(id), queue), args.toArray());
    }

    // ---------- worker side ----------

    /**
     * Returns a task id, or null if nothing is waiting. Claim, RUNNING status, ready_at and the
     * claim token are one atomic step. Higher priority goes first, but a task that waits long
     * enough moves up (see prioq.aging.interval-seconds).
     *
     * The token identifies this claim. ack(), fail(), deadLetter() and extend() must pass the
     * same token, so a slow worker whose claim was recovered (and given to another worker)
     * cannot finish or fail the task any more.
     */
    public String claim(String token) {
        long now = System.currentTimeMillis();
        long deadline = now + visibilityTimeoutSec * 1000;
        return redis.execute(CLAIM, List.of(READY, PROCESSING),
                String.valueOf(deadline), String.valueOf(now), String.valueOf(PRIORITY_SPAN),
                String.valueOf(agingIntervalSec * 1000), token);
    }

    /** Claim with a fresh random token. Tests and tools use this with the overloads below. */
    public String claim() {
        return claim(UUID.randomUUID().toString());
    }

    /** The token of the task's latest claim, or "" if it was never claimed. */
    private String currentToken(String id) {
        Object t = redis.opsForHash().get(taskKey(id), CLAIM_TOKEN_FIELD);
        return t == null ? "" : t.toString();
    }

    /** Heartbeat: extends the visibility deadline. Returns false if the caller no longer holds the claim. */
    public boolean extend(String id, String token) {
        long deadline = System.currentTimeMillis() + visibilityTimeoutSec * 1000;
        Long r = redis.execute(EXTEND, List.of(PROCESSING, taskKey(id)),
                id, String.valueOf(deadline), token);
        return r != null && r == 1;
    }

    /** Heartbeat on behalf of whoever holds the claim now (no ownership check). */
    public boolean extend(String id) {
        return extend(id, currentToken(id));
    }

    /** Empty map means the task does not exist. */
    public Map<String, String> getTask(String id) {
        Map<Object, Object> raw = redis.opsForHash().entries(taskKey(id));
        Map<String, String> out = new HashMap<>();
        raw.forEach((k, v) -> out.put(k.toString(), v.toString()));
        return out;
    }

    /**
     * Completes a task in one atomic step. Returns false if the caller no longer holds the claim
     * (the reaper took the task, and possibly another worker re-claimed it), in which case the
     * late result is ignored.
     */
    public boolean ack(String id, String token, String result) {
        Long r = redis.execute(ACK, List.of(PROCESSING, taskKey(id)),
                id,
                result == null ? "" : result,
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(resultTtlSec),
                token);
        return r != null && r == 1;
    }

    /** Ack on behalf of whoever holds the claim now (no ownership check). */
    public boolean ack(String id, String result) {
        return ack(id, currentToken(id), result);
    }

    public enum FailOutcome { RETRY_SCHEDULED, DEAD_LETTERED, IGNORED }

    /**
     * A normal failure: retry with exponential backoff, or dead-letter after max retries.
     * One atomic step. IGNORED means the caller no longer holds the claim.
     */
    public FailOutcome fail(String id, String token, String error) {
        String err = error == null ? "unknown error" : error;
        long jitter = ThreadLocalRandom.current().nextLong(retryBaseDelayMs / 2 + 1);
        Long r = redis.execute(FAIL, List.of(PROCESSING, SCHEDULED, DEAD),
                id,
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(maxRetries),
                String.valueOf(retryBaseDelayMs),
                String.valueOf(jitter),
                err,
                token);
        if (r == null || r == 0) {
            return FailOutcome.IGNORED;
        }
        return r == 1 ? FailOutcome.RETRY_SCHEDULED : FailOutcome.DEAD_LETTERED;
    }

    /** Fail on behalf of whoever holds the claim now (no ownership check). */
    public FailOutcome fail(String id, String error) {
        return fail(id, currentToken(id), error);
    }

    /**
     * Failure that retrying cannot fix: straight to the dead-letter queue, in one atomic step.
     * Returns false if the caller no longer holds the claim.
     */
    public boolean deadLetter(String id, String token, String error) {
        Long r = redis.execute(DEAD_LETTER, List.of(PROCESSING, DEAD, taskKey(id)),
                id,
                String.valueOf(System.currentTimeMillis()),
                error == null ? "unknown error" : error,
                token);
        return r != null && r == 1;
    }

    /** Dead-letter on behalf of whoever holds the claim now (no ownership check). */
    public boolean deadLetter(String id, String error) {
        return deadLetter(id, currentToken(id), error);
    }

    // ---------- management ----------

    /** Cancels a task that is still waiting. Returns false if it already started or finished. */
    public boolean cancel(String id) {
        Long r = redis.execute(CANCEL, List.of(READY, SCHEDULED, taskKey(id)),
                id, String.valueOf(System.currentTimeMillis()));
        boolean cancelled = r != null && r == 1;
        if (cancelled) {
            redis.expire(taskKey(id), Duration.ofSeconds(resultTtlSec));
        }
        return cancelled;
    }

    /** Moves a dead-lettered task back to READY. Returns false if it is not in the dead-letter queue. */
    public boolean replay(String id) {
        Map<String, String> task = getTask(id);
        if (task.isEmpty()) {
            return false;
        }
        Priority priority = Priority.from(task.getOrDefault("priority", "normal"));
        long score = priority.base * PRIORITY_SPAN + System.currentTimeMillis();
        Long r = redis.execute(REPLAY, List.of(DEAD, READY, taskKey(id)), id, String.valueOf(score));
        return r != null && r == 1;
    }

    /** Newest dead-lettered task ids first. */
    public List<String> deadIds(int limit) {
        Set<String> ids = redis.opsForZSet().reverseRange(DEAD, 0, limit - 1);
        return ids == null ? List.of() : new ArrayList<>(ids);
    }

    // ---------- background jobs ----------

    /** Called by the Scheduler. Returns how many tasks became ready. */
    public long promoteDue() {
        Long n = redis.execute(PROMOTE, List.of(SCHEDULED, READY),
                String.valueOf(System.currentTimeMillis()), String.valueOf(PRIORITY_SPAN));
        return n == null ? 0 : n;
    }

    /** What one reaper pass did: tasks it handled, and how many of those went to the dead-letter queue. */
    public record ReapResult(long recovered, long deadLettered) {}

    /** Called by the Reaper. Recovers tasks whose deadline passed (requeue, or dead-letter after max retries). */
    public ReapResult reapExpired() {
        List<?> r = redis.execute(REAP, List.of(PROCESSING, READY, DEAD),
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(maxRetries),
                String.valueOf(PRIORITY_SPAN));
        if (r == null || r.size() < 2) {
            return new ReapResult(0, 0);
        }
        return new ReapResult(((Number) r.get(0)).longValue(), ((Number) r.get(1)).longValue());
    }

    // ---------- monitoring ----------

    public Map<String, Long> stats() {
        Map<String, Long> m = new LinkedHashMap<>();
        m.put("ready", size(READY));
        m.put("scheduled", size(SCHEDULED));
        m.put("processing", size(PROCESSING));
        m.put("dead", size(DEAD));
        return m;
    }

    private long size(String key) {
        Long n = redis.opsForZSet().zCard(key);
        return n == null ? 0 : n;
    }
}
