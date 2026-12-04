package com.prioq.prioq;

import org.springframework.stereotype.Component;

import java.util.Map;

public final class Handlers {

    private Handlers() {}

    @Component
    public static class SendEmail implements TaskHandler {
        public String name() { return "send_email"; }
        public String execute(Map<String, String> payload) throws Exception {
            Thread.sleep(2000);
            return "Email sent to " + payload.getOrDefault("to", "user@example.com");
        }
    }

    @Component
    public static class GenerateReport implements TaskHandler {
        public String name() { return "generate_report"; }
        public String execute(Map<String, String> payload) throws Exception {
            Thread.sleep(4000);
            return "Report '" + payload.getOrDefault("name", "report") + "' generated";
        }
    }

    @Component
    public static class ResizeImage implements TaskHandler {
        public String name() { return "resize_image"; }
        public String execute(Map<String, String> payload) throws Exception {
            Thread.sleep(3000);
            return "Image resized to " + payload.getOrDefault("width", "800") + "px";
        }
    }

    @Component
    public static class FailTask implements TaskHandler {
        public String name() { return "fail_task"; }
        public String execute(Map<String, String> payload) {
            throw new RuntimeException("Something went wrong!");
        }
    }

    /** Runs 10 seconds. Used for the crash-recovery test. */
    @Component
    public static class SlowTask implements TaskHandler {
        public String name() { return "slow_task"; }
        public String execute(Map<String, String> payload) throws Exception {
            Thread.sleep(10_000);
            return "Slow task finished";
        }
    }

    /** Runs 40 seconds, longer than the 15 s visibility timeout. Used to test worker heartbeats. */
    @Component
    public static class LongTask implements TaskHandler {
        public String name() { return "long_task"; }
        public String execute(Map<String, String> payload) throws Exception {
            Thread.sleep(40_000);
            return "Long task finished";
        }
    }
}