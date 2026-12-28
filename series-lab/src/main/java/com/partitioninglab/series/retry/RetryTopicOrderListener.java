package com.partitioninglab.series.retry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;

/** Fala 10: a mensagem ruim desce pelos tópicos de retry e a partição segue andando. */
@Component
@Profile("retry-topic")
class RetryTopicOrderListener {

    private static final Logger log = LoggerFactory.getLogger(RetryTopicOrderListener.class);

    private final OrderProcessor processor;

    RetryTopicOrderListener(OrderProcessor processor) {
        this.processor = processor;
    }

    @RetryableTopic(attempts = "4", backOff = @BackOff(delay = 1000, multiplier = 2))
    @KafkaListener(topics = "pedidos", groupId = "pedidos-retry-topic")
    void process(String value) {
        processor.process(value);
    }

    @DltHandler
    void onDeadLetter(String value) {
        log.warn("foi para a DLT: {}", value);
    }
}
