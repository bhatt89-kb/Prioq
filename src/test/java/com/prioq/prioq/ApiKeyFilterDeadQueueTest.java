package com.prioq.prioq;

import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Replaying a dead task changes state, so it needs the API key like POST /tasks does. */
class ApiKeyFilterDeadQueueTest {

    @RestController
    public static class Dummy {
        @PostMapping("/dead/{id}/replay")
        public String replay(@PathVariable String id) {
            return "replayed";
        }

        @GetMapping("/dead")
        public String list() {
            return "[]";
        }
    }

    private static MockMvc mvc() {
        return MockMvcBuilders.standaloneSetup(new Dummy())
                .addFilters(new ApiKeyFilter("secret"))
                .build();
    }

    @Test
    void replayWithoutKeyIsRejected() throws Exception {
        mvc().perform(post("/dead/abc/replay")).andExpect(status().isUnauthorized());
    }

    @Test
    void replayWithCorrectKeyIsAllowed() throws Exception {
        mvc().perform(post("/dead/abc/replay").header("X-API-Key", "secret"))
                .andExpect(status().isOk());
    }

    @Test
    void listingDeadTasksStaysOpen() throws Exception {
        mvc().perform(get("/dead")).andExpect(status().isOk());
    }
}
