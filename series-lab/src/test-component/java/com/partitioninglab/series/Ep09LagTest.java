package com.partitioninglab.series;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;

/** Ep. 9: como ler a lag. Os ritmos são fixos e foram escolhidos para formar cada desenho; não são capacidade do Kafka. */
@Testcontainers(disabledWithoutDocker = true)
class Ep09LagTest {

    private static final int SECONDS = 10;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");

    private static KafkaLab lab;

    @BeforeAll
    static void connect() {
        lab = new KafkaLab(KAFKA);
    }

    // Falas 2 e 3
    @Test
    void givenConsumerBehind_whenReadingItsMetrics_thenRecordsLagMaxMatchesTheOffsets() throws Exception {
        Evidence evidence = Evidence.of("ep09", "records-lag-max");
        String topic = lab.topic("lag", 1);
        produce(topic, 500, 0, i -> "k");
        try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("auto.offset.reset", "earliest", "max.poll.records", 100,
                "group.id", "g-lag-max", "enable.auto.commit", false))) {
            consumer.subscribe(List.of(topic));
            int read = 0;
            while (read < 100) {
                read += consumer.poll(Duration.ofMillis(200)).count();
            }
            consumer.commitSync();
            double max = metric(consumer, "records-lag-max");
            long lag = lab.endOffsets(topic, 1).get(0) - lab.committed("g-lag-max").get(0);
            evidence.line("fim do log %d - offset do grupo %d = lag %d", lab.endOffsets(topic, 1).get(0), lab.committed("g-lag-max").get(0), lag);
            evidence.line("records-lag-max, lida das métricas do próprio consumidor: %.0f", max);
            assertThat(lag).isEqualTo(400);
            assertThat(max).isEqualTo(400);
        }
    }

    // Fala 7
    @Test
    void givenBacklogAndEqualRates_whenWatchingLag_thenItIsHighAndStable() throws Exception {
        List<Long> totals = watch("lag-estavel", 1, 200, 20, 20, i -> "k").stream().map(Ep09LagTest::total).toList();
        assertThat(totals).allSatisfy(lag -> assertThat(lag).isBetween(180L, 220L));
    }

    // Fala 7
    @Test
    void givenConsumerSlowerThanProducer_whenWatchingLag_thenItGrows() throws Exception {
        List<Long> totals = watch("lag-crescente", 1, 0, 40, 20, i -> "k").stream().map(Ep09LagTest::total).toList();
        assertThat(totals).isSorted();
        // 20 a mais por segundo, com folga para a partida
        assertThat(totals.getLast()).isBetween(150L, 250L);
    }

    // Fala 8
    @Test
    void givenHotKey_whenWatchingLag_thenItConcentratesInOnePartition() throws Exception {
        List<Map<Integer, Long>> samples = watch("lag-concentrada", 4, 0, 40, 20, i -> i % 5 == 0 ? "cliente-" + i : "cliente-quente");
        long max = samples.getLast().values().stream().mapToLong(Long::longValue).max().orElseThrow();
        assertThat((double) max / total(samples.getLast())).isGreaterThan(0.9);
    }

    // Fala 13
    @Test
    void givenTheSameLag_whenProcessingTimeDiffers_thenTheDelayDiffers() throws Exception {
        Evidence evidence = Evidence.of("ep09", "mesma-lag-tempos-diferentes");
        // 20 e 200 ms ficam acima da resolução do relógio do Windows (uns 16 ms). Com sleep de 2 ms, a razão às vezes não se formava
        for (int round = 1; round <= 3; round++) {
            long fast = drain(20);
            long slow = drain(200);
            evidence.line("rodada %d, lag 50: %d ms para zerar a 20 ms por mensagem, %d ms a 200 ms", round, fast, slow);
            assertThat(slow).isGreaterThan(fast * 5);
        }
    }

    /** Quanto um consumidor leva para zerar uma lag de 50, em ms, contado da primeira mensagem recebida. */
    private long drain(int processingMs) throws Exception {
        String topic = lab.topic("atraso", 1);
        produce(topic, 50, 0, i -> "k");
        try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("auto.offset.reset", "earliest"))) {
            consumer.subscribe(List.of(topic));
            int read = 0;
            long start = 0;
            while (read < 50) {
                var records = consumer.poll(Duration.ofMillis(200));
                if (read == 0 && !records.isEmpty()) {
                    start = System.nanoTime();
                }
                for (var ignored : records) {
                    Thread.sleep(processingMs); // o tempo de processamento é a variável
                    read++;
                }
            }
            return (System.nanoTime() - start) / 1_000_000;
        }
    }

    /** Um consumidor por partição, cada um a consumeRate/s, e o produtor a produceRate/s; uma leitura da lag por segundo. */
    private List<Map<Integer, Long>> watch(String name, int partitions, int backlog, int produceRate, int consumeRate,
                                           IntFunction<String> key) throws Exception {
        Evidence evidence = Evidence.of("ep09", name);
        String topic = lab.topic(name, partitions);
        String group = "g-" + name;
        produce(topic, backlog, 0, key);
        evidence.line("%d partição(ões), atraso inicial %d, produtor %d/s, cada consumidor até %d/s", partitions, backlog, produceRate, consumeRate);
        AtomicBoolean running = new AtomicBoolean(true);
        List<Map<Integer, Long>> samples = new ArrayList<>();
        ExecutorService pool = Executors.newCachedThreadPool();
        List<Future<?>> work = new ArrayList<>();
        try {
            for (int i = 0; i < partitions; i++) {
                int partition = i;
                work.add(pool.submit(() -> {
                    consumeAtRate(topic, partition, group, consumeRate, running);
                    return null;
                }));
            }
            work.add(pool.submit(() -> {
                produce(topic, produceRate * (SECONDS + 1), produceRate, key);
                return null;
            }));
            for (int second = 1; second <= SECONDS; second++) {
                Thread.sleep(1000); // intervalo de amostragem
                Map<Integer, Long> committed = lab.committed(group);
                Map<Integer, Long> lag = new TreeMap<>();
                lab.endOffsets(topic, partitions).forEach((p, end) -> lag.put(p, end - committed.getOrDefault(p, 0L)));
                samples.add(lag);
                evidence.line("t+%2ds  total %4d  por partição %s", second, total(lag), lag);
            }
        } finally {
            running.set(false);
            for (Future<?> future : work) {
                future.get();
            }
            pool.shutdown();
        }
        return samples;
    }

    private static void consumeAtRate(String topic, int partition, String group, int rate, AtomicBoolean running) {
        var topicPartition = new org.apache.kafka.common.TopicPartition(topic, partition);
        try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("group.id", group, "auto.offset.reset", "earliest",
                "max.poll.records", 1, "enable.auto.commit", false))) {
            consumer.assign(List.of(topicPartition));
            long next = System.nanoTime();
            while (running.get()) {
                if (!consumer.poll(Duration.ofMillis(100)).isEmpty()) {
                    next = Math.max(next + 1_000_000_000L / rate, System.nanoTime() - 200_000_000L);
                    LockSupport.parkNanos(next - System.nanoTime());
                    consumer.commitSync();
                }
            }
        }
    }

    /** rate 0: o mais rápido possível. */
    private static void produce(String topic, int count, int rate, IntFunction<String> key) throws Exception {
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            long start = System.nanoTime();
            List<Future<?>> sends = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                if (rate > 0) {
                    LockSupport.parkNanos(start + i * 1_000_000_000L / rate - System.nanoTime());
                }
                sends.add(producer.send(new ProducerRecord<>(topic, key.apply(i), "m" + i)));
            }
            for (Future<?> send : sends) {
                send.get();
            }
        }
    }

    private static double metric(KafkaConsumer<String, String> consumer, String name) {
        return consumer.metrics().entrySet().stream()
                .filter(e -> e.getKey().name().equals(name) && !e.getKey().tags().containsKey("partition"))
                .mapToDouble(e -> (Double) e.getValue().metricValue()).findFirst().orElseThrow();
    }

    private static long total(Map<Integer, Long> lag) {
        return lag.values().stream().mapToLong(Long::longValue).sum();
    }
}
