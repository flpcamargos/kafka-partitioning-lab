package com.partitioninglab.series.retry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/** A regra que falha nas três variações: pedido com valor negativo é inválido. */
@Component
class OrderProcessor {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessor.class);

    void process(String value) {
        if (new BigDecimal(value).signum() < 0) {
            throw new IllegalArgumentException("valor negativo: " + value);
        }
        log.info("pedido processado: {}", value);
    }
}
