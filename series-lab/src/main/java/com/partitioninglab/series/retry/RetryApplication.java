package com.partitioninglab.series.retry;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Demo do ep. 7. Um perfil por vez, para os dois grupos não lerem juntos:
 * {@code ./gradlew :series-lab:run --args="--spring.profiles.active=bloqueante"} (ou {@code retry-topic}, ou {@code permanente}).
 */
@SpringBootApplication
public class RetryApplication {

    public static void main(String[] args) {
        SpringApplication.run(RetryApplication.class, args);
    }
}
