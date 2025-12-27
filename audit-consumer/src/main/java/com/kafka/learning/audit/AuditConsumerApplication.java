package com.kafka.learning.audit;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class AuditConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(AuditConsumerApplication.class, args);
    }
}

