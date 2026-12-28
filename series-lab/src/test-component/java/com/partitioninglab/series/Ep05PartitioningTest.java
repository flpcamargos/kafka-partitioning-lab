package com.partitioninglab.series;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Ep. 5: para onde cada particionador manda os eventos e o que isso faz com a ordem por entidade. */
@Testcontainers(disabledWithoutDocker = true)
class Ep05PartitioningTest {

    private static final int PARTITIONS = 10;
    private static final int EVENTS = 1000;
    private static final int ORDER_PARTITIONS = 4;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");

    private final KafkaLab lab = new KafkaLab(KAFKA);

    // Falas 2 a 5, 10, 11 e 18. Envio espaçado de 1 ms, para o linger fechar lotes pequenos como na POC
    @Test
    void givenSameEvents_whenPartitionerChanges_thenBurstSizeChanges() throws Exception {
        Evidence evidence = Evidence.of("ep05", "particionadores");
        evidence.line("%d eventos de ~150 bytes, %d partições, 1 evento por ms", EVENTS, PARTITIONS);
        evidence.line("%-38s %6s %8s %10s %14s", "envio", "usadas", "máx/méd", "sequência", "trocas");
        Map<String, Result> results = new HashMap<>();
        results.put("rr", measure(evidence, "sem chave, RoundRobinPartitioner", Map.of("partitioner.class", RoundRobinPartitioner.class), 0));
        // O sorteio da partição muda a cada execução: três rodadas mostram quanto o resultado varia
        for (int round = 1; round <= 3; round++) {
            results.put("sticky" + round, measure(evidence, "sem chave, padrão (16 KB), rodada " + round, Map.of(), 0));
        }
        results.put("small", measure(evidence, "sem chave, batch.size=1024", Map.of("batch.size", 1024), 0));
        results.put("key", measure(evidence, "chave com 3 valores", Map.of(), 3));
        evidence.line("máx/méd: partição mais cheia sobre a média; sequência: maior número de eventos seguidos na mesma partição");

        assertThat(results.get("rr").longestRun()).isEqualTo(1);
        for (int round = 1; round <= 3; round++) {
            assertThat(results.get("sticky" + round).longestRun()).isGreaterThan(results.get("small").longestRun());
        }
        assertThat(results.get("small").longestRun()).isGreaterThan(1);
        assertThat(results.get("key").used()).isLessThanOrEqualTo(3);
    }

    // Fala 18: KAFKA-9965. O bug vinha da segunda chamada ao particionador quando um lote fecha, anunciada pelo onNewBatch
    @Test
    void givenRoundRobinPartitioner_whenBatchesCloseOften_thenEveryPartitionGetsTheSame() throws Exception {
        Evidence evidence = Evidence.of("ep05", "kafka-9965");
        for (int partitions : new int[]{2, 3, 10}) {
            for (Map.Entry<String, Map<String, Object>> load : Map.<String, Map<String, Object>>of(
                    "linger.ms=0", Map.of("linger.ms", 0),
                    "linger.ms=5", Map.of("linger.ms", 5),
                    "batch.size=1024", Map.of("batch.size", 1024)).entrySet()) {
                Map<String, Object> config = new HashMap<>(load.getValue());
                config.put("partitioner.class", RoundRobinPartitioner.class);
                String topic = lab.topic("rr", partitions);
                List<Future<RecordMetadata>> sent = new ArrayList<>();
                try (KafkaProducer<String, String> producer = lab.producer(config)) {
                    for (int i = 0; i < 3000; i++) {
                        sent.add(producer.send(new ProducerRecord<>(topic, "x".repeat(150))));
                    }
                }
                for (Future<RecordMetadata> future : sent) {
                    future.get(); // um envio que falhou não pode passar por distribuição desigual
                }
                Map<Integer, Long> perPartition = lab.endOffsets(topic, partitions);
                long max = Collections.max(perPartition.values());
                evidence.line("%d partições, %-16s máx/média %.2f  %s", partitions, load.getKey() + ":",
                        max / (3000.0 / partitions), partitions <= 3 ? perPartition.values() : "");
                assertThat(perPartition).hasSize(partitions);
                assertThat(perPartition.values()).containsOnly(3000L / partitions);
            }
        }
        List<String> methods = Arrays.stream(Partitioner.class.getDeclaredMethods()).map(Method::getName).sorted().toList();
        evidence.line("métodos da interface Partitioner no kafka-clients 4.4.0: %s; o onNewBatch não existe mais", methods);
        assertThat(methods).doesNotContain("onNewBatch");
    }

    // Falas 14 e 15: 3 eventos por ordem, com a abertura mais lenta que a conclusão. São 4 partições porque, com 3, o
    // rodízio poria todos os OPEN numa partição e todos os DONE em outra, e a inversão seria total por construção
    @Test
    void givenThreeEventsPerOrder_whenKeyIsMissing_thenDoneFinishesBeforeOpen() throws Exception {
        Evidence evidence = Evidence.of("ep05", "ordem-por-entidade");
        evidence.line("20 ordens, %d partições, uma thread por partição; OPEN leva 60 ms, os outros 10 ms", ORDER_PARTITIONS);
        for (int round = 1; round <= 3; round++) {
            assertThat(ordersOutOfSequence(evidence, "rodada " + round + ", sem chave (round robin)", false)).isPositive();
            assertThat(ordersOutOfSequence(evidence, "rodada " + round + ", chave = id da ordem", true)).isZero();
        }
    }

    // Fala 17
    @Test
    void givenKafka44Clients_whenLookingForOldPartitioners_thenTheyAreGone() {
        Evidence evidence = Evidence.of("ep05", "classes-removidas");
        for (String name : List.of("org.apache.kafka.clients.producer.internals.DefaultPartitioner",
                "org.apache.kafka.clients.producer.UniformStickyPartitioner")) {
            assertThatThrownBy(() -> Class.forName(name)).isInstanceOf(ClassNotFoundException.class);
            evidence.line("%s: não existe no kafka-clients 4.4.0", name);
        }
        evidence.line("%s: existe", RoundRobinPartitioner.class.getName());
    }

    private record Result(int used, int longestRun) {
    }

    private Result measure(Evidence evidence, String label, Map<String, Object> config, int keys) throws Exception {
        String topic = lab.topic("eventos", PARTITIONS);
        List<Future<RecordMetadata>> sent = new ArrayList<>();
        try (KafkaProducer<String, String> producer = lab.producer(config)) {
            producer.partitionsFor(topic);
            for (int i = 0; i < EVENTS; i++) {
                sent.add(producer.send(new ProducerRecord<>(topic, keys == 0 ? null : "k" + i % keys, "x".repeat(150))));
                Thread.sleep(1); // o ritmo de envio é parte do cenário
            }
        }
        Map<Integer, Integer> count = new HashMap<>();
        int run = 0;
        int longest = 0;
        int switches = 0;
        int previous = -1;
        for (Future<RecordMetadata> future : sent) {
            int partition = future.get().partition();
            count.merge(partition, 1, Integer::sum);
            run = partition == previous ? run + 1 : 1;
            switches += partition == previous ? 0 : 1;
            longest = Math.max(longest, run);
            previous = partition;
        }
        evidence.line("%-38s %3d/%d %8.2f %10d %14d", label, count.size(), PARTITIONS,
                Collections.max(count.values()) / ((double) EVENTS / PARTITIONS), longest, switches);
        return new Result(count.size(), longest);
    }

    private int ordersOutOfSequence(Evidence evidence, String label, boolean keyed) throws Exception {
        String topic = lab.topic("ordens", ORDER_PARTITIONS);
        int orders = 20;
        try (KafkaProducer<String, String> producer = lab.producer(keyed ? Map.of()
                : Map.of("partitioner.class", RoundRobinPartitioner.class))) {
            for (int order = 0; order < orders; order++) {
                for (String status : List.of("OPEN", "PROCESSING", "DONE")) {
                    producer.send(new ProducerRecord<>(topic, keyed ? "ordem-" + order : null, order + ":" + status)).get();
                }
            }
        }

        List<String> finished = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean running = new AtomicBoolean(true);
        try (ExecutorService pool = Executors.newFixedThreadPool(ORDER_PARTITIONS)) {
            for (int i = 0; i < ORDER_PARTITIONS; i++) {
                // Uma thread por partição desde o começo: num grupo, quem entra primeiro leria todas sozinho
                TopicPartition partition = new TopicPartition(topic, i);
                pool.submit(() -> {
                    try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("auto.offset.reset", "earliest"))) {
                        consumer.assign(List.of(partition));
                        while (running.get()) {
                            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                                Thread.sleep(record.value().endsWith("OPEN") ? 60 : 10); // a abertura custa mais
                                finished.add(record.value());
                            }
                        }
                    }
                    return null;
                });
            }
            try {
                await().atMost(Duration.ofSeconds(60)).until(() -> finished.size() == orders * 3);
            } finally {
                running.set(false);
            }
        }

        int inverted = 0;
        for (int order = 0; order < orders; order++) {
            if (finished.indexOf(order + ":DONE") < finished.indexOf(order + ":OPEN")) {
                inverted++;
            }
        }
        evidence.line("%s: %d de %d ordens com DONE terminando antes do OPEN", label, inverted, orders);
        evidence.line("  ordem 1 terminou assim: %s", finished.stream().filter(v -> v.startsWith("1:")).toList());
        return inverted;
    }
}
