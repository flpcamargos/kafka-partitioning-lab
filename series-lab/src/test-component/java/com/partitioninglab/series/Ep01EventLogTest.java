package com.partitioninglab.series;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Ep. 1: produtor e consumidor desacoplados, retenção por tempo e compactação. */
@Testcontainers(disabledWithoutDocker = true)
class Ep01EventLogTest {

    // O padrão do broker confere a retenção a cada 5 min e compacta com calma: aqui o intervalo é curto só para a demo
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS", "500")
            .withEnv("KAFKA_LOG_CLEANER_BACKOFF_MS", "500")
            .withEnv("KAFKA_LOG_INITIAL_TASK_DELAY_MS", "500");

    private final KafkaLab lab = new KafkaLab(KAFKA);

    // Falas 11 e 12
    @Test
    void givenSlowConsumer_whenProducerWrites_thenProducerDoesNotWaitForIt() throws Exception {
        Evidence evidence = Evidence.of("ep01", "produtor-nao-espera");
        int events = 200;
        int processingMs = 40;
        evidence.line("%d eventos, um envio confirmado por vez; o consumidor lê ao mesmo tempo e leva pelo menos %d ms em cada um",
                events, processingMs);
        for (int round = 1; round <= 3; round++) {
            long aloneMs = produce(lab.topic("pix-sozinho", 1), events);
            produceWithSlowConsumer(evidence, round, events, processingMs, aloneMs);
        }
    }

    private void produceWithSlowConsumer(Evidence evidence, int round, int events, int processingMs, long aloneMs) throws Exception {
        String topic = lab.topic("pix-recebido", 1);
        AtomicInteger processed = new AtomicInteger();
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch ready = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> slowConsumer = pool.submit(() -> {
                try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("auto.offset.reset", "earliest"))) {
                    consumer.assign(List.of(new TopicPartition(topic, 0)));
                    consumer.poll(Duration.ofMillis(100));
                    ready.countDown();
                    while (running.get() && processed.get() < events) {
                        for (var ignored : consumer.poll(Duration.ofMillis(200))) {
                            Thread.sleep(processingMs); // o custo de processamento é a variável da demo
                            processed.incrementAndGet();
                        }
                    }
                }
                return null;
            });
            try {
                assertThat(ready.await(30, TimeUnit.SECONDS)).isTrue();
                long start = System.nanoTime();
                long producedMs = produce(topic, events);
                int processedMeanwhile = processed.get();
                slowConsumer.get(60, TimeUnit.SECONDS);
                long consumedMs = (System.nanoTime() - start) / 1_000_000;

                evidence.line("rodada %d: produtor sozinho %d ms; com o consumidor lento %d ms, e nesse tempo ele processou %d e deixou %d na fila; o consumidor terminou em %d ms",
                        round, aloneMs, producedMs, processedMeanwhile, events - processedMeanwhile, consumedMs);
                assertThat(processedMeanwhile).as("o consumidor trabalha durante o envio").isPositive();
                assertThat(processedMeanwhile).as("e fica para trás").isLessThan(events / 2);
                assertThat(producedMs).as("o produtor não segue o ritmo do consumidor").isLessThan(consumedMs / 2);
            } finally {
                running.set(false);
            }
        }
    }

    /** Envia um evento por vez, esperando a confirmação do broker; devolve os ms gastos. */
    private long produce(String topic, int events) throws Exception {
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            producer.partitionsFor(topic); // o primeiro contato com o broker fica fora da medição
            long start = System.nanoTime();
            for (int i = 0; i < events; i++) {
                producer.send(new ProducerRecord<>(topic, "pix " + i)).get();
            }
            return (System.nanoTime() - start) / 1_000_000;
        }
    }

    // Fala 15: quem apaga é a retenção
    @Test
    void givenConsumedEvents_whenRetentionExpires_thenRetentionDeletesThem() throws Exception {
        Evidence evidence = Evidence.of("ep01", "retencao-apaga");
        for (int round = 1; round <= 3; round++) {
            String topic = lab.topic("pix-recebido", 1, Map.of("retention.ms", "6000", "segment.ms", "1000"));
            TopicPartition partition = new TopicPartition(topic, 0);
            long start = System.nanoTime();
            send(topic, null, "pix 1", "pix 2", "pix 3");

            assertThat(KafkaLab.values(lab.readAll(topic))).hasSize(3);
            assertThat(KafkaLab.values(lab.readAll(topic))).hasSize(3);
            evidence.line("rodada %d: lido duas vezes, os 3 eventos continuam no log (retention.ms=6000)", round);

            try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of())) {
                await().atMost(Duration.ofSeconds(40)).pollInterval(Duration.ofMillis(300))
                        .until(() -> consumer.beginningOffsets(List.of(partition)).get(partition) == 3L);
                evidence.line("rodada %d: %.1f s depois da escrita, primeiro offset disponível = 3, fim do log = %d",
                        round, (System.nanoTime() - start) / 1e9, consumer.endOffsets(List.of(partition)).get(partition));
            }
            assertThat(lab.readAll(topic)).isEmpty();
        }
        evidence.line("uma leitura desde o começo agora traz 0 eventos, e os offsets não recomeçam do zero");
    }

    // Fala 21
    @Test
    void givenCompactedTopic_whenCleanerRuns_thenKeepsLastValueOfEachKey() throws Exception {
        Evidence evidence = Evidence.of("ep01", "compactacao");
        String topic = lab.topic("saldo-por-conta", 1, Map.of("cleanup.policy", "compact",
                "segment.ms", "1000", "min.cleanable.dirty.ratio", "0.01", "delete.retention.ms", "100"));
        for (int balance = 1; balance <= 5; balance++) {
            send(topic, "conta-A", "A=" + balance * 100);
            send(topic, "conta-B", "B=" + balance * 10);
        }
        evidence.line("antes: %s", KafkaLab.values(lab.readAll(topic)));

        // O segmento ativo nunca é compactado: uma escrita depois de segment.ms fecha o anterior
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(1)).until(() -> {
            send(topic, "conta-C", "C=1");
            return lab.readAll(topic).stream().filter(r -> !"conta-C".equals(r.key())).count() == 2;
        });

        var after = lab.readAll(topic).stream().filter(r -> !"conta-C".equals(r.key())).toList();
        evidence.line("depois da compactação: %s", after.stream()
                .map(r -> "offset " + r.offset() + " " + r.value()).collect(Collectors.joining(", ")));
        evidence.line("as escritas na conta-C só servem para fechar o segmento: o segmento ativo não é compactado");
        assertThat(KafkaLab.values(after)).containsExactly("A=500", "B=50");
        assertThat(after.getFirst().offset()).isEqualTo(8); // compactar não renumera os offsets
    }

    private void send(String topic, String key, String... values) throws Exception {
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            for (String value : values) {
                producer.send(new ProducerRecord<>(topic, key, value)).get();
            }
        }
    }
}
