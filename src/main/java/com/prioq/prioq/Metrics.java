package com.prioq.prioq;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class Metrics {

    public final Counter completed;
    public final Counter failed;
    public final Counter deadLettered;

    public Metrics(MeterRegistry registry, TaskBroker broker) {
        completed = Counter.builder("prioq.tasks.completed").register(registry);
        failed = Counter.builder("prioq.tasks.failed").register(registry);
        deadLettered = Counter.builder("prioq.tasks.dead_lettered").register(registry);

        for (String queue : new String[]{"ready", "scheduled", "processing", "dead"}) {
            Gauge.builder("prioq.queue.size", () -> broker.stats().getOrDefault(queue, 0L))
                    .tag("queue", queue)
                    .register(registry);
        }
    }
}