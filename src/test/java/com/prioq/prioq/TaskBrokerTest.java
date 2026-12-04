package com.prioq.prioq;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {
        "prioq.worker.enabled=false",
        "prioq.visibility-timeout-seconds=1",
        "prioq.retry.base-delay-ms=50"
})
@Import(TestcontainersConfiguration.class)
class TaskBrokerTest {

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
    void highPriorityRunsFirstAndFifoWithinPriority() throws Exception {
        String low = broker.enqueue("send_email", Priority.LOW);
        Thread.sleep(5);
        String high1 = broker.enqueue("send_email", Priority.HIGH);
        Thread.sleep(5);
        String normal = broker.enqueue("send_email", Priority.NORMAL);
        Thread.sleep(5);
        String high2 = broker.enqueue("send_email", Priority.HIGH);

        assertEquals(high1, broker.claim());
        assertEquals(high2, broker.claim());
        assertEquals(normal, broker.claim());
        assertEquals(low, broker.claim());
        assertNull(broker.claim());
    }

    @Test
    void sameIdempotencyKeyReturnsSameTask() {
        var a = broker.submit("send_email", Priority.NORMAL, 0, null, "order-1");
        var b = broker.submit("send_email", Priority.NORMAL, 0, null, "order-1");
        assertTrue(a.created());
        assertFalse(b.created());
        assertEquals(a.id(), b.id());
    }

    @Test
    void cancelWorksOnceThenConflicts() {
        String id = broker.schedule("send_email", Priority.NORMAL, 60);
        assertTrue(broker.cancel(id));
        assertFalse(broker.cancel(id));
        assertEquals("CANCELLED", broker.getTask(id).get("status"));
    }

    @Test
    void cancelFailsOnceTaskIsRunning() {
        String id = broker.enqueue("send_email", Priority.NORMAL);
        assertEquals(id, broker.claim());
        assertFalse(broker.cancel(id));
    }

    @Test
    void failingTaskRetriesThenGoesToDeadLetter() throws Exception {
        String id = broker.enqueue("fail_task", Priority.NORMAL);

        for (int attempt = 1; attempt <= 3; attempt++) {
            String claimed = null;
            for (int i = 0; i < 20 && claimed == null; i++) {
                broker.promoteDue();
                claimed = broker.claim();
                if (claimed == null) Thread.sleep(100);
            }
            assertEquals(id, claimed, "attempt " + attempt);
            broker.fail(id, "boom");
        }

        Map<String, String> task = broker.getTask(id);
        assertEquals("FAILED", task.get("status"));
        assertEquals("3", task.get("retries"));
        assertTrue(broker.deadIds(10).contains(id));
    }

    @Test
    void replayMovesDeadTaskBackWithFreshRetries() {
        String id = broker.enqueue("fail_task", Priority.NORMAL);
        broker.claim();
        broker.deadLetter(id, "permanent");
        assertTrue(broker.replay(id));
        assertEquals("0", broker.getTask(id).get("retries"));
        assertEquals(id, broker.claim());
    }

    @Test
    void crashedTaskIsRecoveredByReaper() throws Exception {
        String id = broker.enqueue("slow_task", Priority.NORMAL);
        assertEquals(id, broker.claim());   // worker "crashes": never acks

        Thread.sleep(1500);                 // visibility timeout is 1s in tests
        broker.reapExpired();               // the background Reaper may have done it already

        Map<String, String> task = broker.getTask(id);
        assertEquals("PENDING", task.get("status"));
        assertEquals("1", task.get("retries"));
        assertEquals(id, broker.claim());   // another worker can take it
    }

    @Test
    void heartbeatKeepsLongTaskFromBeingReaped() throws Exception {
        String id = broker.enqueue("long_task", Priority.NORMAL);
        assertEquals(id, broker.claim());   // 1 s visibility timeout in tests

        for (int i = 0; i < 4; i++) {       // 2 s in total, longer than the timeout
            Thread.sleep(500);
            assertTrue(broker.extend(id));  // heartbeat pushes the deadline forward
        }
        broker.reapExpired();

        assertEquals("RUNNING", broker.getTask(id).get("status"));
        assertEquals("0", broker.getTask(id).get("retries"));
    }
}