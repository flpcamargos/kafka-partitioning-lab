package com.partitioninglab.series.retry;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/** Fala 9: tenta de novo no lugar, a cada segundo, e segura a partição enquanto isso. */
@Configuration
@Profile("bloqueante")
class BlockingOrderListener {

    private final OrderProcessor processor;

    BlockingOrderListener(OrderProcessor processor) {
        this.processor = processor;
    }

    @Bean
    DefaultErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, 30L));
    }

    @KafkaListener(topics = "pedidos", groupId = "pedidos-bloqueante")
    void process(String value) {
        processor.process(value);
    }
}
