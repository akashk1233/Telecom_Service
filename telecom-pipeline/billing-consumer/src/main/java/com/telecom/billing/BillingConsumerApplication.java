package com.telecom.billing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = "com.telecom")
public class BillingConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(BillingConsumerApplication.class, args);
    }
}
