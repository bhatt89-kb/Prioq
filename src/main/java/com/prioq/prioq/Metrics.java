package com.prioq.prioq;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class Metrics {

    public final Counter completed;
    public final Counter failed;
    public final Counter deadLettered;

    /** Time a worker spends running one task attempt (successful or not). */
    public final Timer taskDuration;

    /** Time a task waited in READY before a worker claimed it. */
    public final Timer queueWait;

    public Metrics(MeterRegistry registry, TaskBroker broker) {
        completed = Counter.builder("prioq.tasks.completed").register(registry);
        failed = Counter.builder("prioq.tasks.failed").register(registry);
        deadLettered = Counter.builder("prioq.tasks.dead_lettered").register(registry);

        taskDuration = Timer.builder("prioq.task.duration")
                .description("Time spent running one task attempt")
                .publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(2))
                .register(registry);

        queueWait = Timer.builder("prioq.queue.wait")
                .description("Time a task waited in the ready queue before being claimed")
                .publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(5))
                .register(registry);

        for (String queue : new String[]{"ready", "scheduled", "processing", "dead"}) {
            Gauge.builder("prioq.queue.size", () -> broker.stats().getOrDefault(queue, 0L))
                    .tag("queue", queue)
                    .register(registry);
        }
    }
}