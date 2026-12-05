package com.prioq.prioq;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
public class TaskController {

    private final TaskBroker broker;

    public TaskController(TaskBroker broker) {
        this.broker = broker;
    }

    @PostMapping("/tasks")
    public ResponseEntity<Map<String, Object>> create(
            @Valid @RequestBody CreateTaskRequest req,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {

        Priority priority = req.priority() == null || req.priority().isBlank()
                ? Priority.NORMAL : Priority.from(req.priority());
        long delay = req.delaySeconds() == null ? 0 : req.delaySeconds();

        TaskBroker.Submission s = broker.submit(req.name(), priority, delay, req.payload(), idempotencyKey);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", s.id());
        body.put("created", s.created());

        // 201 for a new task, 200 when the idempotency key matched an existing one
        HttpStatus status = s.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status)
                .location(URI.create("/tasks/" + s.id()))
                .body(body);
    }

    @GetMapping("/tasks/{id}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable String id) {
        Map<String, String> task = broker.getTask(id);
        if (task.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "task not found"));
        }
        return ResponseEntity.ok(view(id, task));
    }

    @DeleteMapping("/tasks/{id}")
    public ResponseEntity<Map<String, Object>> cancel(@PathVariable String id) {
        if (broker.getTask(id).isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "task not found"));
        }
        if (!broker.cancel(id)) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", "task already started or finished, cannot cancel"));
        }
        return ResponseEntity.ok(Map.of("id", id, "status", "CANCELLED"));
    }

    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return broker.stats();
    }

    /** Task hash as JSON: payload entries are grouped under "payload". */
    static Map<String, Object> view(String id, Map<String, String> task) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", id);
        task.forEach((k, v) -> {
            if (!k.startsWith("p:") && !k.equals("claim_token")) {
                out.put(k, v);
            }
        });
        out.put("payload", TaskBroker.payloadOf(task));
        return out;
    }
}