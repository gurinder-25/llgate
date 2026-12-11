package com.gurinder.llgate;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class LlgateApplication {
    public static void main(String[] args) {
        SpringApplication.run(LlgateApplication.class, args);
    }
}
