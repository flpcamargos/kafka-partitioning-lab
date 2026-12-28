package com.partitioninglab.series;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Ep. 4: aumentar partições muda o destino das chaves, e share groups passam do teto. */
@Testcontainers(disabledWithoutDocker = true)
class Ep04ScalingTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1");

    private final KafkaLab lab = new KafkaLab(KAFKA);

    // Fala 8, e ep. 5, fala 17
    @Test
    void givenKeyedEvents_whenPartitionsIncrease_thenKeysMoveAndOldDataStays() throws Exception {
        Evidence evidence = Evidence.of("ep04", "alter-partitions");
        String topic = lab.topic("pagamentos", 6);
        Map<String, Integer> before = sendOnePerClient(topic, "antes");
        Map<Integer, Long> offsetsBefore = lab.endOffsets(topic, 6);

        try (Admin admin = lab.admin()) {
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(12))).all().get();
        }
        Map<String, Integer> after = new LinkedHashMap<>();
        // Um produtor novo já enxerga as 12 partições; um antigo só depois do metadata.max.age.ms (5 min)
        await().atMost(Duration.ofSeconds(20)).until(() -> lab.endOffsets(topic, 12).size() == 12);
        after.putAll(sendOnePerClient(topic, "depois"));

        long moved = before.keySet().stream().filter(key -> !before.get(key).equals(after.get(key))).count();
        evidence.line("100 chaves (cliente-0 a cliente-99), de 6 para 12 partições");
        evidence.line("chaves que mudaram de partição: %d de 100", moved);
        evidence.line("cliente-42: partição %d antes, partição %d depois", before.get("cliente-42"), after.get("cliente-42"));
        // Os roteiros dos ep. 3 a 5 usam cliente-42 com 3 partições e o alter para 12
        String three = lab.topic("pagamentos", 3);
        evidence.line("cliente-42 num tópico de 3 partições: partição %d", sendOnePerClient(three, "x").get("cliente-42"));
        String movedKey = before.keySet().stream().filter(key -> !before.get(key).equals(after.get(key))).findFirst().orElseThrow();
        evidence.line("%s: partição %d antes, partição %d depois", movedKey, before.get(movedKey), after.get(movedKey));

        List<ConsumerRecord<String, String>> all = lab.readAll(topic);
        List<String> places = all.stream().filter(r -> movedKey.equals(r.key()))
                .map(r -> r.value() + " na partição " + r.partition()).sorted().toList();
        evidence.line("eventos de %s no log: %s", movedKey, places);
        offsetsBefore.forEach((partition, offset) -> assertThat(all.stream()
                .filter(r -> r.partition() == partition && "antes".equals(r.value())).count()).isEqualTo(offset));
        evidence.line("os 100 eventos antigos continuam nas partições de antes: o Kafka não move dados");
        assertThat(moved).isPositive();
        assertThat(places).hasSize(2);
    }

    // Falas 17 e 18
    @Test
    void givenShareGroup_whenConsumersExceedPartitions_thenAllReceiveAndRedeliveryBreaksOrder() throws Exception {
        Evidence evidence = Evidence.of("ep04", "share-group");
        String topic = lab.topic("pagamentos", 2);
        String group = "extrato-share";
        int consumers = 5;
        int events = 60;
        try (Admin admin = lab.admin()) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.GROUP, group);
            admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
                    new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET)))).all().get();
        }

        Map<Integer, Integer> perConsumer = new ConcurrentHashMap<>();
        List<String> deliveries = java.util.Collections.synchronizedList(new ArrayList<>());
        // Cinco falhas, e não uma: a reentrega às vezes vem na hora, sem nenhum offset maior no meio
        List<Long> failingOffsets = List.of(5L, 10L, 15L, 20L, 25L);
        AtomicInteger accepted = new AtomicInteger();
        Set<Long> released = ConcurrentHashMap.newKeySet();
        AtomicBoolean running = new AtomicBoolean(true);
        try (ExecutorService pool = Executors.newFixedThreadPool(consumers)) {
            List<Future<?>> workers = new ArrayList<>();
            try {
            for (int id = 0; id < consumers; id++) {
                int consumerId = id;
                workers.add(pool.submit(() -> {
                    try (KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(Map.of(
                            "bootstrap.servers", KAFKA.getBootstrapServers(), "group.id", group,
                            "share.acknowledgement.mode", "explicit", "max.poll.records", 1,
                            "share.acquire.mode", "record_limit"),
                            new StringDeserializer(), new StringDeserializer())) {
                        consumer.subscribe(List.of(topic));
                        while (running.get()) {
                            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                                Thread.sleep(50); // processamento
                                boolean fail = record.partition() == 0 && failingOffsets.contains(record.offset())
                                        && released.add(record.offset());
                                consumer.acknowledge(record, fail ? AcknowledgeType.RELEASE : AcknowledgeType.ACCEPT);
                                if (record.partition() == 0) {
                                    deliveries.add(record.offset() + (fail ? " (falhou)" : ""));
                                }
                                if (!fail) {
                                    accepted.incrementAndGet();
                                    perConsumer.merge(consumerId, 1, Integer::sum);
                                }
                            }
                            consumer.commitSync();
                        }
                    }
                    return null;
                }));
            }
            // O describe falha com GroupIdNotFound até o primeiro consumidor entrar
            await().atMost(Duration.ofSeconds(30)).ignoreExceptionsInstanceOf(ExecutionException.class).until(() -> {
                try (Admin admin = lab.admin()) {
                    return admin.describeShareGroups(List.of(group)).all().get().get(group).members().size() == consumers;
                }
            });
            try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
                for (int i = 0; i < events; i++) {
                    producer.send(new ProducerRecord<>(topic, i % 2, null, "p" + i)).get();
                }
            }
            await().atMost(Duration.ofSeconds(60)).until(() -> accepted.get() >= events);
            } finally {
                running.set(false); // sem isto, uma espera que falha deixa o close do pool preso
            }
            for (Future<?> worker : workers) {
                worker.get();
            }
        }

        evidence.line("%d consumidores num share group, tópico com 2 partições, %d eventos", consumers, events);
        evidence.line("eventos por consumidor: %s", new TreeMap<>(perConsumer));
        evidence.line("offsets da partição 0 na ordem em que o processamento terminou: %s", deliveries);
        assertThat(accepted.get()).isEqualTo(events);
        assertThat(perConsumer.size()).isGreaterThan(2);
        int overtaken = 0;
        for (long offset : failingOffsets) {
            List<String> larger = deliveries.subList(deliveries.indexOf(offset + " (falhou)") + 1, deliveries.indexOf(String.valueOf(offset)))
                    .stream().filter(other -> Long.parseLong(other.replace(" (falhou)", "")) > offset).toList();
            evidence.line("offset %d falhou; terminaram antes da reentrega dele: %s", offset, larger);
            overtaken += larger.isEmpty() ? 0 : 1;
        }
        evidence.line("reentregas ultrapassadas por offsets maiores: %d de %d", overtaken, failingOffsets.size());
        assertThat(overtaken).as("a reentrega tira a partição de ordem").isPositive();
    }

    private Map<String, Integer> sendOnePerClient(String topic, String value) throws Exception {
        Map<String, Integer> partitions = new LinkedHashMap<>();
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            for (int i = 0; i < 100; i++) {
                partitions.put("cliente-" + i, producer.send(new ProducerRecord<>(topic, "cliente-" + i, value)).get().partition());
            }
        }
        return partitions;
    }
}
