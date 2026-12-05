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

/** A worker whose claim was recovered must not be able to finish a task that another worker now holds. */
@SpringBootTest(properties = {
        "prioq.worker.enabled=false",
        "prioq.visibility-timeout-seconds=1",
        "prioq.retry.base-delay-ms=50"
})
@Import(TestcontainersConfiguration.class)
class TaskBrokerClaimTokenTest {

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
    void staleWorkerCannotFinishATaskAnotherWorkerReclaimed() throws Exception {
        String id = broker.enqueue("slow_task", Priority.NORMAL);
        assertEquals(id, broker.claim("worker-a"));

        Thread.sleep(1500);                      // worker A is too slow: its claim expires
        broker.reapExpired();                    // the task goes back to READY
        assertEquals(id, broker.claim("worker-b"));   // worker B now holds the claim

        // Worker A wakes up and tries everything it could do with the old claim
        assertFalse(broker.ack(id, "worker-a", "stale result"));
        assertEquals(TaskBroker.FailOutcome.IGNORED, broker.fail(id, "worker-a", "stale failure"));
        assertFalse(broker.deadLetter(id, "worker-a", "stale dead letter"));
        assertFalse(broker.extend(id, "worker-a"));

        Map<String, String> task = broker.getTask(id);
        assertEquals("RUNNING", task.get("status"));
        assertEquals("1", task.get("retries"), "only the reaper recovery should have counted");
        assertNull(task.get("result"));
        assertTrue(broker.deadIds(10).isEmpty());

        // Worker B, which holds the claim, can still finish the task
        assertTrue(broker.ack(id, "worker-b", "real result"));
        assertEquals("COMPLETED", broker.getTask(id).get("status"));
        assertEquals("real result", broker.getTask(id).get("result"));
    }

    @Test
    void holderOfTheClaimCanExtendAndAck() {
        String id = broker.enqueue("send_email", Priority.NORMAL);
        assertEquals(id, broker.claim("worker-a"));

        assertTrue(broker.extend(id, "worker-a"));
        assertFalse(broker.extend(id, "someone-else"));
        assertFalse(broker.ack(id, "someone-else", "nope"));
        assertTrue(broker.ack(id, "worker-a", "done"));
        assertEquals("done", broker.getTask(id).get("result"));
    }
}
