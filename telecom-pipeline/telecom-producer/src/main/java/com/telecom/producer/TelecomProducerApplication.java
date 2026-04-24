package com.telecom.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = "com.telecom")
public class TelecomProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(TelecomProducerApplication.class, args);
    }
}
