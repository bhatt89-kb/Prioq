package com.prioq.prioq;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Temporary test endpoints. Phase 3 replaces these with the real REST API. */
@RestController
public class DemoController {

    private final TaskBroker broker;

    public DemoController(TaskBroker broker) {
        this.broker = broker;
    }

    // 5 tasks of mixed priority
    @GetMapping("/demo")
    public List<String> demo() throws InterruptedException {
        String[][] jobs = {
                {"send_email", "low"},
                {"generate_report", "high"},
                {"send_email", "normal"},
                {"resize_image", "high"},
                {"not_a_real_task", "normal"}
        };
        List<String> out = new ArrayList<>();
        for (String[] j : jobs) {
            String id = broker.enqueue(j[0], Priority.from(j[1]));
            out.add(j[1] + " " + j[0] + " " + id);
            Thread.sleep(5); // distinct timestamps so FIFO order is exact
        }
        return out;
    }

    // Delayed tasks: run after 5 and 10 seconds
    @GetMapping("/demo/schedule")
    public List<String> demoSchedule() {
        return List.of(
                "send_email in 5s: " + broker.schedule("send_email", Priority.NORMAL, 5),
                "generate_report in 10s: " + broker.schedule("generate_report", Priority.HIGH, 10));
    }

    // A task that always fails: watch the retries and the dead-letter queue
    @GetMapping("/demo/fail")
    public String demoFail() {
        return "fail_task: " + broker.enqueue("fail_task", Priority.HIGH);
    }

    // A 10-second task: kill the app while it runs to test crash recovery
    @GetMapping("/demo/slow")
    public String demoSlow() {
        return "slow_task: " + broker.enqueue("slow_task", Priority.NORMAL);
    }

    // How many tasks are in each queue
    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return broker.stats();
    }

    @GetMapping("/tasks/{id}")
    public Map<String, String> task(@PathVariable String id) {
        return broker.getTask(id);
    }
}
