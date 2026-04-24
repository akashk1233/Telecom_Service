package com.telecom.fraud;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = "com.telecom")
public class FraudConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(FraudConsumerApplication.class, args);
    }
}
