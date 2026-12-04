package com.prioq.prioq;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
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

    private void loop() {
        log.info("Worker started");
        while (running) {
            String id = broker.claim();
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

            ScheduledFuture<?> beat = heartbeats.scheduleAtFixedRate(() -> {
                try {
                    broker.extend(id);
                } catch (Exception e) {
                    log.warn("Heartbeat failed for {}: {}", id, e.getMessage());
                }
            }, 5, 5, TimeUnit.SECONDS);

            try {
                String result = registry.run(data.get("task"), TaskBroker.payloadOf(data));
                broker.ack(id, result);
                metrics.completed.increment();
                log.info("Completed {} -> {}", id, result);
            } catch (PermanentFailureException e) {
                broker.deadLetter(id, e.getMessage());
                metrics.deadLettered.increment();
                log.warn("Dead-lettered {} (no retry): {}", id, e.getMessage());
            } catch (Exception e) {
                broker.fail(id, e.getMessage());
                metrics.failed.increment();
                log.warn("Failed {} (retry or dead-letter): {}", id, e.getMessage());
            } finally {
                beat.cancel(false);
            }
        }
        log.info("Worker stopped");
    }
}