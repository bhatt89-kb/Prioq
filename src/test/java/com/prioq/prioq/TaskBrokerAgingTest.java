package com.prioq.prioq;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** Priority aging with a 1 second interval: a task moves up one level per second of waiting. */
@SpringBootTest(properties = {
        "prioq.worker.enabled=false",
        "prioq.aging.interval-seconds=1"
})
@Import(TestcontainersConfiguration.class)
class TaskBrokerAgingTest {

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
    void lowTaskThatWaitedTwoLevelsBeatsANewHighTask() throws Exception {
        String low = broker.enqueue("send_email", Priority.LOW);
        Thread.sleep(2300);                       // LOW -> NORMAL -> HIGH after 2 s
        String high = broker.enqueue("send_email", Priority.HIGH);

        assertEquals(low, broker.claim(), "the aged low task has waited longer, so it goes first");
        assertEquals(high, broker.claim());
    }

    @Test
    void partiallyAgedTaskStillLosesToAHighTask() throws Exception {
        String low = broker.enqueue("send_email", Priority.LOW);
        Thread.sleep(1200);                       // only one level up: LOW -> NORMAL
        String high = broker.enqueue("send_email", Priority.HIGH);

        assertEquals(high, broker.claim());
        assertEquals(low, broker.claim());
    }
}