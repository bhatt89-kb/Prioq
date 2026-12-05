package com.prioq.prioq;

import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Tests the filter alone, with a stand-in controller, so no Redis is needed. */
class ApiKeyFilterTest {

    @RestController
    public static class Dummy {
        @PostMapping("/tasks")
        public ResponseEntity<String> create() {
            return ResponseEntity.status(201).body("created");
        }

        @DeleteMapping("/tasks/{id}")
        public String cancel(@PathVariable String id) {
            return "cancelled";
        }

        @GetMapping("/tasks/{id}")
        public String read(@PathVariable String id) {
            return "task";
        }

        @GetMapping("/stats")
        public String stats() {
            return "stats";
        }
    }

    private static MockMvc mvc(String key) {
        return MockMvcBuilders.standaloneSetup(new Dummy())
                .addFilters(new ApiKeyFilter(key))
                .build();
    }

    @Test
    void postWithoutKeyIsRejected() throws Exception {
        mvc("secret").perform(post("/tasks")).andExpect(status().isUnauthorized());
    }

    @Test
    void postWithWrongKeyIsRejected() throws Exception {
        mvc("secret").perform(post("/tasks").header("X-API-Key", "nope"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void postWithCorrectKeyIsAllowed() throws Exception {
        mvc("secret").perform(post("/tasks").header("X-API-Key", "secret"))
                .andExpect(status().isCreated());
    }

    @Test
    void deleteWithoutKeyIsRejectedAndWithKeyAllowed() throws Exception {
        MockMvc mvc = mvc("secret");
        mvc.perform(delete("/tasks/abc")).andExpect(status().isUnauthorized());
        mvc.perform(delete("/tasks/abc").header("X-API-Key", "secret")).andExpect(status().isOk());
    }

    @Test
    void readsStayOpen() throws Exception {
        MockMvc mvc = mvc("secret");
        mvc.perform(get("/tasks/abc")).andExpect(status().isOk());
        mvc.perform(get("/stats")).andExpect(status().isOk());
    }

    @Test
    void emptyKeyDisablesTheCheck() throws Exception {
        mvc("").perform(post("/tasks")).andExpect(status().isCreated());
    }
}
