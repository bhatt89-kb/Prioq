package com.prioq.prioq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Releases delayed tasks (and retries) when their time arrives. It never runs tasks itself. */
@Component
@ConditionalOnProperty(name = "prioq.scheduler.enabled", havingValue = "true", matchIfMissing = true)
public class Scheduler {

    private static final Logger log = LoggerFactory.getLogger(Scheduler.class);

    private final TaskBroker broker;

    public Scheduler(TaskBroker broker) {
        this.broker = broker;
    }

    @Scheduled(fixedDelay = 1000)
    public void promote() {
        long n = broker.promoteDue();
        if (n > 0) {
            log.info("Scheduler: {} task(s) are now ready", n);
        }
    }
}
