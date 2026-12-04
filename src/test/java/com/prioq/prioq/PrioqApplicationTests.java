package com.prioq.prioq;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "prioq.worker.enabled=false")
class PrioqApplicationTests {

    @Test
    void contextLoads() {
    }

}
