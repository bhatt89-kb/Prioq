package com.prioq.prioq;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * An idempotency key and its task are written in one atomic step.
 * (The crash window itself cannot be reproduced in a test: a Redis script either runs fully or not at all.)
 */
@SpringBootTest(properties = {
        "prioq.worker.enabled=false",
        "prioq.visibility-timeout-seconds=1",
        "prioq.retry.base-delay-ms=50"
})
@Import(TestcontainersConfiguration.class)
class TaskBrokerIdempotencyTest {

    @Autowired TaskBroker broker;
    @Autowired StringRedisTemplate redis;

    @BeforeEach
    void clean() {
        Set<String> keys = redis.keys("*");
        if (keys != null && !keys.isEmpty()) {
            redis.delete(keys);
        }
    }

    @Test
    void keyTaskAndQueueEntryAreWrittenTogether() {
        var s = broker.submit("send_email", Priority.NORMAL, 0, Map.of("to", "a@b.c"), "order-1");

        assertTrue(s.created());
        assertEquals(s.id(), redis.opsForValue().get("idem:order-1"));
        assertTrue(Boolean.TRUE.equals(redis.hasKey(TaskBroker.taskKey(s.id()))));
        assertNotNull(redis.opsForZSet().score(TaskBroker.READY, s.id()));
        Long ttl = redis.getExpire("idem:order-1");
        assertNotNull(ttl);
        assertTrue(ttl > 0 && ttl <= 86_400, "the key should expire after 24 h, was " + ttl);
        assertEquals("a@b.c", TaskBroker.payloadOf(broker.getTask(s.id())).get("to"));
    }

    @Test
    void secondSubmitWithSameKeyWritesNothing() {
        var first = broker.submit("send_email", Priority.NORMAL, 0, null, "order-2");
        var second = broker.submit("send_email", Priority.HIGH, 0, null, "order-2");

        assertTrue(first.created());
        assertFalse(second.created());
        assertEquals(first.id(), second.id());
        assertEquals(1L, redis.opsForZSet().zCard(TaskBroker.READY));
        assertEquals("normal", broker.getTask(first.id()).get("priority"), "the original task is untouched");
    }

    @Test
    void delayedTaskWithKeyGoesToScheduledOnce() {
        var first = broker.submit("send_email", Priority.NORMAL, 60, null, "order-3");
        var second = broker.submit("send_email", Priority.NORMAL, 60, null, "order-3");

        assertTrue(first.created());
        assertFalse(second.created());
        assertEquals(1L, redis.opsForZSet().zCard(TaskBroker.SCHEDULED));
        assertEquals(0L, redis.opsForZSet().zCard(TaskBroker.READY));
    }

    @Test
    void submitWithoutKeyAlwaysCreatesANewTask() {
        var a = broker.submit("send_email", Priority.NORMAL, 0, null, null);
        var b = broker.submit("send_email", Priority.NORMAL, 0, null, "");

        assertTrue(a.created());
        assertTrue(b.created());
        assertNotEquals(a.id(), b.id());
        assertEquals(2L, redis.opsForZSet().zCard(TaskBroker.READY));
    }

    @Test
    void concurrentSubmitsWithSameKeyCreateExactlyOneTask() throws Exception {
        int n = 20;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<TaskBroker.Submission>> futures = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            futures.add(pool.submit(() -> {
                go.await();
                return broker.submit("send_email", Priority.NORMAL, 0, null, "order-race");
            }));
        }
        go.countDown();

        Set<String> ids = new HashSet<>();
        int created = 0;
        for (Future<TaskBroker.Submission> f : futures) {
            TaskBroker.Submission s = f.get(15, TimeUnit.SECONDS);
            ids.add(s.id());
            if (s.created()) created++;
        }
        pool.shutdown();

        assertEquals(1, ids.size(), "every caller must get the same task id");
        assertEquals(1, created, "exactly one caller creates the task");
        assertEquals(1L, redis.opsForZSet().zCard(TaskBroker.READY));
    }
}
