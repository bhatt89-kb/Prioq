package com.prioq.prioq;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class TaskController {

    private static final List<String> TEXT_FIELDS = List.of("task", "priority", "status", "result", "error");
    private static final List<String> NUMBER_FIELDS = List.of("retries", "created_at", "started_at", "finished_at", "next_run_at");

    private final TaskBroker broker;
    private final TaskRegistry registry;

    public TaskController(TaskBroker broker, TaskRegistry registry) {
        this.broker = broker;
        this.registry = registry;
    }

    /** Create a task (immediate, or delayed with delaySeconds). */
    @PostMapping("/tasks")
    public ResponseEntity<Map<String, Object>> create(@Valid @RequestBody CreateTaskRequest req) {
        if (!registry.has(req.task())) {
            throw new ApiException(HttpStatus.BAD_REQUEST,
                    "Unknown task '" + req.task() + "'. Available tasks: " + registry.names());
        }
        Priority priority = Priority.from(req.priority() == null ? "normal" : req.priority());
        long delay = req.delaySeconds() == null ? 0 : req.delaySeconds();

        TaskBroker.Submission s = broker.submit(req.task(), priority, delay, req.payload(), req.idempotencyKey());

        Map<String, Object> body = view(s.id(), broker.getTask(s.id()));
        body.put("duplicate", !s.created());
        return ResponseEntity.status(s.created() ? HttpStatus.CREATED : HttpStatus.OK).body(body);
    }

    /** Status and result of one task. */
    @GetMapping("/tasks/{id}")
    public Map<String, Object> get(@PathVariable String id) {
        return view(id, existing(id));
    }

    /** Cancel a task that has not started yet. */
    @DeleteMapping("/tasks/{id}")
    public Map<String, Object> cancel(@PathVariable String id) {
        Map<String, String> task = existing(id);
        if (!broker.cancel(id)) {
            throw new ApiException(HttpStatus.CONFLICT,
                    "Task is " + task.get("status") + " and can no longer be cancelled");
        }
        return view(id, broker.getTask(id));
    }

    /** Tasks that failed permanently, newest first. */
    @GetMapping("/dead")
    public List<Map<String, Object>> dead(@RequestParam(defaultValue = "20") int limit) {
        int capped = Math.max(1, Math.min(limit, 100));
        List<Map<String, Object>> out = new ArrayList<>();
        for (String id : broker.deadIds(capped)) {
            out.add(view(id, broker.getTask(id)));
        }
        return out;
    }

    /** Put a dead-lettered task back in the queue with a fresh retry budget. */
    @PostMapping("/dead/{id}/replay")
    public Map<String, Object> replay(@PathVariable String id) {
        existing(id);
        if (!broker.replay(id)) {
            throw new ApiException(HttpStatus.CONFLICT, "Task is not in the dead-letter queue");
        }
        return view(id, broker.getTask(id));
    }

    /** Number of tasks in each queue. */
    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return broker.stats();
    }

    // ---------- helpers ----------

    private Map<String, String> existing(String id) {
        Map<String, String> task = broker.getTask(id);
        if (task.isEmpty()) {
            throw new ApiException(HttpStatus.NOT_FOUND, "Task '" + id + "' not found");
        }
        return task;
    }

    private Map<String, Object> view(String id, Map<String, String> task) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", id);
        for (String k : TEXT_FIELDS) {
            if (task.containsKey(k)) {
                out.put(k, task.get(k));
            }
        }
        for (String k : NUMBER_FIELDS) {
            if (task.containsKey(k)) {
                try {
                    out.put(k, Long.parseLong(task.get(k)));
                } catch (NumberFormatException e) {
                    out.put(k, task.get(k));
                }
            }
        }
        Map<String, String> payload = TaskBroker.payloadOf(task);
        if (!payload.isEmpty()) {
            out.put("payload", payload);
        }
        return out;
    }
}
