package io.github.sse.example;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class SseExampleApplication {

    public static void main(final String[] args) {
        SpringApplication.run(SseExampleApplication.class, args);
    }
}
