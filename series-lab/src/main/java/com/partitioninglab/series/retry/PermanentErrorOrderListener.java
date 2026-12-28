package com.partitioninglab.series.retry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;

/** Fala 14: erro permanente não passa pelos tópicos de retry, vai direto para a DLT. */
@Component
@Profile("permanente")
class PermanentErrorOrderListener {

    private static final Logger log = LoggerFactory.getLogger(PermanentErrorOrderListener.class);

    private final OrderProcessor processor;

    PermanentErrorOrderListener(OrderProcessor processor) {
        this.processor = processor;
    }

    @RetryableTopic(attempts = "4", backOff = @BackOff(delay = 1000, multiplier = 2), exclude = IllegalArgumentException.class)
    @KafkaListener(topics = "pedidos", groupId = "pedidos-permanente")
    void process(String value) {
        processor.process(value);
    }

    @DltHandler
    void onDeadLetter(String value) {
        log.warn("foi para a DLT: {}", value);
    }
}
