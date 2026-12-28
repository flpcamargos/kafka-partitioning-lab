package com.partitioninglab.series;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/** Ep. 6: idempotência que se desliga sozinha, transações, zumbis e a ordem entre processar e commitar. */
@Testcontainers(disabledWithoutDocker = true)
class Ep06DeliveryGuaranteesTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");

    private final KafkaLab lab = new KafkaLab(KAFKA);

    // Fala 6
    @Test
    void givenConflictingConfig_whenIdempotenceIsNotExplicit_thenItTurnsOffWithOnlyAnInfoLog() {
        Evidence evidence = Evidence.of("ep06", "idempotencia-desligada");
        record Case(String label, Map<String, Object> config) {
        }
        // O produtor não falha nem avisa em WARN: a única pista é uma linha de INFO
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        Logger producerConfigLog = (Logger) LoggerFactory.getLogger(ProducerConfig.class);
        log.start();
        producerConfigLog.addAppender(log);
        List<Boolean> effective = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        for (Case c : List.of(new Case("padrões", Map.of()),
                new Case("acks=1", Map.of("acks", "1")),
                new Case("retries=0", Map.of("retries", 0)))) {
            log.list.clear();
            boolean idempotent = effectiveConfig(c.config()).getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG);
            evidence.line("%-16s -> enable.idempotence efetivo = %s", c.label(), idempotent);
            effective.add(idempotent);
            log.list.stream().filter(event -> event.getFormattedMessage().contains("Idempotence will be disabled")).forEach(event -> {
                evidence.line("  log do cliente: %s %s", event.getLevel(), event.getFormattedMessage());
                warnings.add(event.getLevel().toString());
            });
        }
        producerConfigLog.detachAppender(log);
        assertThat(warnings).containsExactly("INFO", "INFO");
        // Este conflito não desliga a idempotência: o produtor nem sobe
        Throwable inFlight = catchThrowable(() -> effectiveConfig(Map.of("max.in.flight.requests.per.connection", 6)));
        evidence.line("max.in.flight=6  -> %s: %s", inFlight.getClass().getSimpleName(), inFlight.getMessage());
        assertThat(inFlight).isInstanceOf(ConfigException.class);
        Throwable explicit = catchThrowable(() -> effectiveConfig(Map.of("acks", "1", "enable.idempotence", true)));
        evidence.line("acks=1 com enable.idempotence=true explícito -> %s: %s", explicit.getClass().getSimpleName(), explicit.getMessage());
        assertThat(effective).containsExactly(true, false, false);
        assertThat(explicit).isInstanceOf(ConfigException.class);
    }

    // Falas 8 e 11
    @Test
    void givenAbortedTransaction_whenReading_thenOnlyReadUncommittedSeesIt() throws Exception {
        Evidence evidence = Evidence.of("ep06", "transacao-abortada");
        String topic = lab.topic("lancamentos", 3);
        try (KafkaProducer<String, String> producer = lab.producer(Map.of("transactional.id", "tx-abort"))) {
            producer.initTransactions();
            transaction(producer, topic, "abortada", false);
            transaction(producer, topic, "confirmada", true);
        }
        List<String> uncommitted = KafkaLab.values(lab.readAll(topic));
        List<String> committed = KafkaLab.values(lab.readAll(topic, Map.of("isolation.level", "read_committed")));
        evidence.line("duas transações em 3 partições: a primeira abortada, a segunda confirmada");
        evidence.line("read_uncommitted (padrão): %s", uncommitted);
        evidence.line("read_committed:            %s", committed);
        assertThat(uncommitted).hasSize(6);
        assertThat(committed).hasSize(3).allMatch(v -> v.startsWith("confirmada"));
    }

    // Fala 16
    @Test
    void givenTransactionInThreePartitions_whenConsumerReadsTwo_thenItSeesPartOfIt() throws Exception {
        Evidence evidence = Evidence.of("ep06", "leitura-parcial");
        String topic = lab.topic("lancamentos", 3);
        try (KafkaProducer<String, String> producer = lab.producer(Map.of("transactional.id", "tx-partial"))) {
            producer.initTransactions();
            transaction(producer, topic, "transferencia", true);
        }
        List<String> seen = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("isolation.level", "read_committed"))) {
            List<TopicPartition> two = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
            consumer.assign(two);
            consumer.seekToBeginning(two);
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(r -> seen.add(r.value()));
                return seen.size() >= 2;
            });
        }
        evidence.line("transação confirmada em 3 partições; o consumidor lê só as partições 0 e 1");
        evidence.line("ele vê %d de 3 registros, mesmo com read_committed: %s", seen.size(), seen);
        assertThat(seen).hasSize(2);
    }

    // Fala 9: o consumo e a escrita do resultado são confirmados juntos
    @Test
    void givenReadProcessWrite_whenCrashBeforeCommit_thenRetryLeavesOneResult() throws Exception {
        Evidence evidence = Evidence.of("ep06", "ler-processar-escrever");
        String input = lab.topic("entrada", 1);
        String output = lab.topic("saida", 1);
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            for (int i = 1; i <= 3; i++) {
                producer.send(new ProducerRecord<>(input, "pedido-" + i)).get();
            }
        }
        String group = "processador";
        Map<String, Object> consumerConfig = Map.of("group.id", group, "auto.offset.reset", "earliest",
                "enable.auto.commit", false, "isolation.level", "read_committed");

        for (boolean crash : new boolean[]{true, false}) {
            try (KafkaConsumer<String, String> consumer = lab.consumer(consumerConfig);
                 KafkaProducer<String, String> producer = lab.producer(Map.of("transactional.id", "tx-rpw"))) {
                producer.initTransactions();
                consumer.subscribe(List.of(input));
                List<ConsumerRecord<String, String>> batch = new ArrayList<>();
                await().atMost(Duration.ofSeconds(30)).until(() -> {
                    consumer.poll(Duration.ofMillis(200)).forEach(batch::add);
                    return batch.size() == 3;
                });
                producer.beginTransaction();
                batch.forEach(r -> producer.send(new ProducerRecord<>(output, r.value() + "-ok")));
                producer.sendOffsetsToTransaction(Map.of(new TopicPartition(input, 0), new OffsetAndMetadata(3)), consumer.groupMetadata());
                producer.flush();
                if (crash) {
                    producer.abortTransaction();
                } else {
                    producer.commitTransaction();
                }
            }
            evidence.line("%s: offset do grupo = %s", crash ? "1ª tentativa, falhou antes do commit" : "2ª tentativa, com commit",
                    lab.committed(group).getOrDefault(0, null));
        }
        List<String> all = KafkaLab.values(lab.readAll(output));
        List<String> committed = KafkaLab.values(lab.readAll(output, Map.of("isolation.level", "read_committed")));
        evidence.line("no log de saída: %d registros; visíveis com read_committed: %s", all.size(), committed);
        assertThat(all).hasSize(6);
        assertThat(committed).containsExactly("pedido-1-ok", "pedido-2-ok", "pedido-3-ok");
        assertThat(lab.committed(group)).containsEntry(0, 3L);
    }

    // Fala 10
    @Test
    void givenTwoProducersWithSameTransactionalId_whenOldOneWrites_thenItIsFenced() throws Exception {
        Evidence evidence = Evidence.of("ep06", "zumbi");
        String topic = lab.topic("lancamentos", 1);
        try (KafkaProducer<String, String> zombie = lab.producer(Map.of("transactional.id", "tx-zumbi"));
             KafkaProducer<String, String> current = lab.producer(Map.of("transactional.id", "tx-zumbi"))) {
            zombie.initTransactions();
            zombie.beginTransaction();
            zombie.send(new ProducerRecord<>(topic, "do-zumbi-antes")).get();
            current.initTransactions(); // mesma id: a época sobe e a transação aberta do antigo é abortada

            Throwable refused = catchThrowable(() -> {
                zombie.send(new ProducerRecord<>(topic, "do-zumbi-depois")).get();
                zombie.commitTransaction();
            });
            current.beginTransaction();
            current.send(new ProducerRecord<>(topic, "do-atual"));
            current.commitTransaction();

            Throwable cause = refused instanceof KafkaException || refused.getCause() == null ? refused : refused.getCause();
            evidence.line("o produtor antigo tentou escrever e recebeu: %s", cause.getClass().getSimpleName());
            List<String> visible = KafkaLab.values(lab.readAll(topic, Map.of("isolation.level", "read_committed")));
            evidence.line("visível com read_committed: %s", visible);
            assertThat(cause).isInstanceOfAny(ProducerFencedException.class, InvalidProducerEpochException.class);
            assertThat(visible).containsExactly("do-atual");
        }
    }

    // Fala 12
    @Test
    void givenCrashInTheMiddle_whenCommitOrderChanges_thenLosesOrRepeats() throws Exception {
        Evidence evidence = Evidence.of("ep06", "ordem-do-commit");
        List<String> commitFirst = processWithCrash(true);
        List<String> processFirst = processWithCrash(false);
        evidence.line("5 mensagens, uma por poll; o consumidor cai no meio da m3 e outro assume");
        evidence.line("salvar e depois processar (at-most-once):  processadas %s", commitFirst);
        evidence.line("processar e depois salvar (at-least-once): processadas %s", processFirst);
        assertThat(commitFirst).containsExactly("m1", "m2", "m4", "m5");
        assertThat(processFirst).containsExactly("m1", "m2", "m3", "m3", "m4", "m5");
    }

    private List<String> processWithCrash(boolean commitBeforeProcessing) throws Exception {
        String topic = lab.topic("pedidos", 1);
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            for (int i = 1; i <= 5; i++) {
                producer.send(new ProducerRecord<>(topic, "m" + i)).get();
            }
        }
        Map<String, Object> config = Map.of("group.id", "commit-" + commitBeforeProcessing, "auto.offset.reset", "earliest",
                "enable.auto.commit", false, "max.poll.records", 1);
        List<String> processed = new ArrayList<>();
        boolean crashed = false;
        while (true) {
            try (KafkaConsumer<String, String> consumer = lab.consumer(config)) {
                consumer.subscribe(List.of(topic));
                long idleSince = System.nanoTime();
                boolean stop = false;
                while (!stop) {
                    for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                        idleSince = System.nanoTime();
                        boolean crashNow = !crashed && record.value().equals("m3");
                        if (commitBeforeProcessing) {
                            consumer.commitSync();
                            if (!crashNow) {
                                processed.add(record.value());
                            }
                        } else {
                            processed.add(record.value());
                            if (!crashNow) {
                                consumer.commitSync();
                            }
                        }
                        if (crashNow) {
                            crashed = true;
                            stop = true;
                        }
                    }
                    if (crashed && !stop && processed.contains("m5")) {
                        return processed;
                    }
                    if (System.nanoTime() - idleSince > Duration.ofSeconds(20).toNanos()) {
                        throw new IllegalStateException("parou em " + processed);
                    }
                }
            }
        }
    }

    private void transaction(KafkaProducer<String, String> producer, String topic, String label, boolean commit) {
        producer.beginTransaction();
        for (int partition = 0; partition < 3; partition++) {
            producer.send(new ProducerRecord<>(topic, partition, null, label + "-p" + partition));
        }
        producer.flush();
        if (commit) {
            producer.commitTransaction();
        } else {
            producer.abortTransaction();
        }
    }

    private static ProducerConfig effectiveConfig(Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>(Map.of("bootstrap.servers", "localhost:9092",
                "key.serializer", StringSerializer.class, "value.serializer", StringSerializer.class));
        config.putAll(overrides);
        return new ProducerConfig(config);
    }
}
