package com.prioq.prioq;

import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class TaskRegistry {

    private final Map<String, TaskHandler> handlers = new HashMap<>();

    // Spring injects every TaskHandler bean automatically
    public TaskRegistry(List<TaskHandler> all) {
        for (TaskHandler h : all) {
            handlers.put(h.name(), h);
        }
    }

    public boolean has(String name) {
        return handlers.containsKey(name);
    }

    public List<String> names() {
        return handlers.keySet().stream().sorted().toList();
    }

    public String run(String name, Map<String, String> payload) throws Exception {
        TaskHandler handler = handlers.get(name);
        if (handler == null) {
            throw new PermanentFailureException("No handler registered for '" + name + "'");
        }
        return handler.execute(payload);
    }
}
