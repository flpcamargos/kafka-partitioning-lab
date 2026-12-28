package com.partitioninglab.series;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Ep. 3: ordem por partição, o limite entre polls e os padrões do cliente 4.4. */
@Testcontainers(disabledWithoutDocker = true)
class Ep03ConsumerGroupTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");

    private final KafkaLab lab = new KafkaLab(KAFKA);

    // Fala 4: a ordem é por partição, e não do tópico
    @Test
    void givenThreePartitions_whenReadingTheTopic_thenOrderHoldsOnlyInsideEachPartition() throws Exception {
        Evidence evidence = Evidence.of("ep03", "ordem-por-particao");
        String topic = lab.topic("pagamentos", 3);
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            for (int i = 1; i <= 12; i++) {
                producer.send(new ProducerRecord<>(topic, i % 3, null, String.valueOf(i))).get();
            }
        }

        List<ConsumerRecord<String, String>> read = lab.readAll(topic);

        List<Integer> global = read.stream().map(r -> Integer.valueOf(r.value())).toList();
        evidence.line("ordem de escrita: 1, 2, 3 ... 12");
        evidence.line("ordem de leitura: %s", global);
        for (int partition = 0; partition < 3; partition++) {
            int p = partition;
            List<Integer> inPartition = read.stream().filter(r -> r.partition() == p)
                    .map(r -> Integer.valueOf(r.value())).toList();
            evidence.line("partição %d: %s", p, inPartition);
            assertThat(inPartition).isSorted().hasSize(4);
        }
        assertThat(global).isNotEqualTo(global.stream().sorted().toList());
    }

    // Fala 9, com o limite de 5 min encurtado para 6 s
    @Test
    void givenConsumerStuckBetweenPolls_whenMaxPollIntervalPasses_thenPartitionGoesToAnother() throws Exception {
        Evidence evidence = Evidence.of("ep03", "max-poll-interval");
        for (int round = 1; round <= 3; round++) {
            evidence.line("rodada %d", round);
            stopPollingAndLosePartition(evidence, "extrato-travado-" + round);
        }
    }

    private void stopPollingAndLosePartition(Evidence evidence, String group) throws Exception {
        String topic = lab.topic("pagamentos", 1);
        Map<String, Object> config = Map.of("group.id", group, "max.poll.interval.ms", 6000,
                "enable.auto.commit", false, "auto.offset.reset", "earliest", "max.poll.records", 1);
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            producer.send(new ProducerRecord<>(topic, "pagamento-1")).get();
        }

        try (KafkaConsumer<String, String> stuck = lab.consumer(config);
             KafkaConsumer<String, String> other = lab.consumer(config)) {
            stuck.subscribe(List.of(topic));
            await().atMost(Duration.ofSeconds(30)).until(() -> !stuck.poll(Duration.ofMillis(200)).isEmpty());
            long lastPoll = System.nanoTime();
            evidence.line("consumidor A recebeu a mensagem e parou de chamar poll() (max.poll.interval.ms=6000)");

            other.subscribe(List.of(topic));
            String[] redelivered = new String[1];
            await().atMost(Duration.ofSeconds(40)).until(() -> {
                other.poll(Duration.ofMillis(200)).forEach(r -> redelivered[0] = r.value());
                return redelivered[0] != null;
            });
            double seconds = (System.nanoTime() - lastPoll) / 1e9;
            evidence.line("consumidor B recebeu a partição e a mesma mensagem (%s) %.1f s depois", redelivered[0], seconds);

            assertThat(redelivered[0]).isEqualTo("pagamento-1");
            assertThat(seconds).isGreaterThanOrEqualTo(5.5);
            assertThatThrownBy(stuck::commitSync).isInstanceOf(CommitFailedException.class);
            evidence.line("quando A tenta commitar, recebe CommitFailedException: ele já não faz parte do grupo");
        }
    }

    // Falas 9, 14, 15, 16 e 17; ep. 5, falas 4, 16 e 17; ep. 6, falas 3, 5, 7 e 11
    @Test
    void givenKafka44Clients_whenReadingDefaults_thenMatchTheScripts() {
        Evidence evidence = Evidence.of("ep03", "padroes-dos-clientes");
        Map<String, Object> consumer = Map.of("enable.auto.commit", true, "auto.commit.interval.ms", 5000,
                "auto.offset.reset", "latest", "max.poll.interval.ms", 300000, "heartbeat.interval.ms", 3000,
                "group.protocol", "classic", "isolation.level", "read_uncommitted");
        Map<String, Object> producer = Map.of("acks", "all", "enable.idempotence", true, "retries", 2147483647,
                "delivery.timeout.ms", 120000, "max.in.flight.requests.per.connection", 5, "batch.size", 16384,
                "partitioner.adaptive.partitioning.enable", true, "linger.ms", 5L);

        evidence.line("consumidor, kafka-clients 4.4.0:");
        consumer.keySet().stream().sorted().forEach(name ->
                evidence.line("  %s = %s", name, ConsumerConfig.configDef().defaultValues().get(name)));
        evidence.line("produtor, kafka-clients 4.4.0:");
        producer.keySet().stream().sorted().forEach(name ->
                evidence.line("  %s = %s", name, ProducerConfig.configDef().defaultValues().get(name)));
        evidence.line("  partitioner.class = %s", ProducerConfig.configDef().defaultValues().get("partitioner.class"));

        assertThat(ConsumerConfig.configDef().defaultValues()).containsAllEntriesOf(consumer);
        assertThat(ProducerConfig.configDef().defaultValues()).containsAllEntriesOf(producer);
        assertThat(ProducerConfig.configDef().defaultValues().get("partitioner.class")).isNull();
    }
}
