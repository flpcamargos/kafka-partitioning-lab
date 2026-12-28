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
        String topic = lab.topic("pix-recebido", 1);
        int events = 200;
        int processingMs = 20;
        String group = "extrato-lento";
        long producedMs;
        long lagWhenProducerFinished;
        long consumedMs;

        try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of("group.id", group,
                "auto.offset.reset", "earliest", "max.poll.records", 10, "enable.auto.commit", false))) {
            consumer.subscribe(List.of(topic));
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                consumer.poll(Duration.ofMillis(100));
                return !consumer.assignment().isEmpty();
            });

            long start = System.nanoTime();
            try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
                for (int i = 0; i < events; i++) {
                    producer.send(new ProducerRecord<>(topic, "pix " + i));
                }
                producer.flush();
            }
            producedMs = (System.nanoTime() - start) / 1_000_000;
            lagWhenProducerFinished = events - lab.committed(group).getOrDefault(0, 0L);

            int read = 0;
            while (read < events) {
                var records = consumer.poll(Duration.ofSeconds(1));
                for (var ignored : records) {
                    Thread.sleep(processingMs); // o custo de processamento é a variável da demo
                    read++;
                }
                consumer.commitSync();
            }
            consumedMs = (System.nanoTime() - start) / 1_000_000;
        }

        evidence.line("%d eventos; o consumidor leva %d ms em cada um", events, processingMs);
        evidence.line("o produtor terminou em %d ms, com lag de %d no consumidor", producedMs, lagWhenProducerFinished);
        evidence.line("o consumidor terminou em %d ms", consumedMs);
        assertThat(lagWhenProducerFinished).isEqualTo(events);
        assertThat(consumedMs).isGreaterThanOrEqualTo((long) events * processingMs);
        assertThat(producedMs).isLessThan(consumedMs);
    }

    // Fala 15: quem apaga é a retenção
    @Test
    void givenConsumedEvents_whenRetentionExpires_thenRetentionDeletesThem() throws Exception {
        Evidence evidence = Evidence.of("ep01", "retencao-apaga");
        String topic = lab.topic("pix-recebido", 1, Map.of("retention.ms", "6000", "segment.ms", "1000"));
        TopicPartition partition = new TopicPartition(topic, 0);
        long start = System.nanoTime();
        send(topic, null, "pix 1", "pix 2", "pix 3");

        assertThat(KafkaLab.values(lab.readAll(topic))).hasSize(3);
        assertThat(KafkaLab.values(lab.readAll(topic))).hasSize(3);
        evidence.line("lido duas vezes: os 3 eventos continuam no log (retention.ms=6000)");

        try (KafkaConsumer<String, String> consumer = lab.consumer(Map.of())) {
            await().atMost(Duration.ofSeconds(40)).pollInterval(Duration.ofMillis(300))
                    .until(() -> consumer.beginningOffsets(List.of(partition)).get(partition) == 3L);
            evidence.line("%.1f s depois da escrita: primeiro offset disponível = 3, fim do log = %d",
                    (System.nanoTime() - start) / 1e9, consumer.endOffsets(List.of(partition)).get(partition));
        }
        assertThat(lab.readAll(topic)).isEmpty();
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
