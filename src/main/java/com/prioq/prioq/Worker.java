package com.prioq.prioq;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import java.util.Map;

@Component
@ConditionalOnProperty(name = "prioq.worker.enabled", havingValue = "true", matchIfMissing = true)
public class Worker {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final TaskBroker broker;
    private final TaskRegistry registry;
    private final Metrics metrics;

    private volatile boolean running = false;
    private Thread thread;

    // Extends the visibility deadline of the task this worker is running
    private final ScheduledExecutorService heartbeats =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "prioq-heartbeat");
                t.setDaemon(true);
                return t;
            });

    public Worker(TaskBroker broker, TaskRegistry registry, Metrics metrics) {
        this.broker = broker;
        this.registry = registry;
        this.metrics = metrics;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        running = true;
        thread = new Thread(this::loop, "prioq-worker");
        thread.start();
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        log.info("Shutdown requested, finishing current task...");
        running = false;
        if (thread != null) {
            thread.join(35_000);
        }
        heartbeats.shutdownNow();
    }

    private static long number(String s) {
        try {
            return s == null ? 0 : Long.parseLong(s);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private void loop() {
        log.info("Worker started");
        while (running) {
            // Identifies this claim: only the holder of the token can ack, fail or extend the task
            final String token = UUID.randomUUID().toString();
            String id = broker.claim(token);
            if (id == null) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                continue;
            }

            Map<String, String> data = broker.getTask(id);
            log.info("Running {} ({}) attempt {} id={}", data.get("task"), data.get("priority"),
                    Integer.parseInt(data.getOrDefault("retries", "0")) + 1, id);

            // Queue wait: from the moment the task became ready until this claim
            long startedAt = number(data.get("started_at"));
            long readyAt = number(data.get("ready_at"));
            if (startedAt > 0 && readyAt > 0) {
                metrics.queueWait.record(Math.max(0, startedAt - readyAt), TimeUnit.MILLISECONDS);
            }

            ScheduledFuture<?> beat = heartbeats.scheduleAtFixedRate(() -> {
                try {
                    if (!broker.extend(id, token)) {
                        log.warn("Lost the claim on {}: the heartbeat was rejected", id);
                    }
                } catch (Exception e) {
                    log.warn("Heartbeat failed for {}: {}", id, e.getMessage());
                }
            }, 5, 5, TimeUnit.SECONDS);

            long t0 = System.nanoTime();
            try {
                String result = registry.run(data.get("task"), TaskBroker.payloadOf(data));
                if (broker.ack(id, token, result)) {
                    metrics.completed.increment();
                    log.info("Completed {} -> {}", id, result);
                } else {
                    log.warn("Ignored late result for {}: the task was no longer claimed by this worker", id);
                }
            } catch (PermanentFailureException e) {
                if (broker.deadLetter(id, token, e.getMessage())) {
                    metrics.deadLettered.increment();
                    log.warn("Dead-lettered {} (no retry): {}", id, e.getMessage());
                } else {
                    log.warn("Ignored late dead-letter for {}: the task was no longer claimed by this worker", id);
                }
            } catch (Exception e) {
                TaskBroker.FailOutcome outcome = broker.fail(id, token, e.getMessage());
                if (outcome != TaskBroker.FailOutcome.IGNORED) {
                    metrics.failed.increment();
                }
                if (outcome == TaskBroker.FailOutcome.DEAD_LETTERED) {
                    metrics.deadLettered.increment();
                }
                log.warn("Failed {} ({}): {}", id, outcome, e.getMessage());
            } finally {
                metrics.taskDuration.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);
                beat.cancel(false);
            }
        }
        log.info("Worker stopped");
    }
}
