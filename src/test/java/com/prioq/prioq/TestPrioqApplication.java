package com.prioq.prioq;

import org.springframework.boot.SpringApplication;

public class TestPrioqApplication {

	public static void main(String[] args) {
		SpringApplication.from(PrioqApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
