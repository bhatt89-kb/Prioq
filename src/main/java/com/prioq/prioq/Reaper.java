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
    private final Metrics metrics;

    public Reaper(TaskBroker broker, Metrics metrics) {
        this.broker = broker;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelay = 5000)
    public void reap() {
        TaskBroker.ReapResult r = broker.reapExpired();
        if (r.deadLettered() > 0) {
            // Tasks that ran out of retries because their worker kept crashing
            metrics.deadLettered.increment(r.deadLettered());
        }
        if (r.recovered() > 0) {
            log.warn("Reaper: recovered {} expired task(s), {} of them dead-lettered",
                    r.recovered(), r.deadLettered());
        }
    }
}