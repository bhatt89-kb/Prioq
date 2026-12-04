package com.prioq.prioq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Recovers tasks that a worker claimed but never finished (crash, kill, timeout). */
@Component
@ConditionalOnProperty(name = "prioq.scheduler.enabled", havingValue = "true", matchIfMissing = true)
public class Reaper {

    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    private final TaskBroker broker;

    public Reaper(TaskBroker broker) {
        this.broker = broker;
    }

    @Scheduled(fixedDelay = 5000)
    public void reap() {
        long n = broker.reapExpired();
        if (n > 0) {
            log.warn("Reaper: recovered {} expired task(s)", n);
        }
    }
}
