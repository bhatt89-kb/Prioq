package com.prioq.prioq;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@RestController
public class DeadLetterController {

    private final TaskBroker broker;

    public DeadLetterController(TaskBroker broker) {
        this.broker = broker;
    }

    @GetMapping("/dead")
    public List<Map<String, Object>> list(@RequestParam(defaultValue = "20") int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 100));
        List<Map<String, Object>> out = new ArrayList<>();
        for (String id : broker.deadIds(safeLimit)) {
            Map<String, String> task = broker.getTask(id);
            if (!task.isEmpty()) {
                out.add(TaskController.view(id, task));
            }
        }
        return out;
    }

    @PostMapping("/dead/{id}/replay")
    public ResponseEntity<Map<String, Object>> replay(@PathVariable String id) {
        if (broker.getTask(id).isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "task not found"));
        }
        if (!broker.replay(id)) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", "task is not in the dead-letter queue"));
        }
        return ResponseEntity.ok(Map.of("id", id, "status", "PENDING"));
    }
}