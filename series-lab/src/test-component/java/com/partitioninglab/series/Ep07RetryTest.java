package com.partitioninglab.series;

import com.partitioninglab.series.retry.RetryApplication;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Ep. 7: retry bloqueante, retry topics, DLT, erro permanente e a DLQ dos share groups. */
@Testcontainers(disabledWithoutDocker = true)
class Ep07RetryTest {

    // Um Kafka por teste: os listeners da demo usam nomes de tópico fixos
    @Container
    final KafkaContainer kafka = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1");

    private KafkaLab lab;

    @BeforeEach
    void createTopic() throws Exception {
        lab = new KafkaLab(kafka);
        try (Admin admin = lab.admin()) {
            admin.createTopics(List.of(new NewTopic("pedidos", 1, (short) 1))).all().get();
        }
    }

    // Falas 2 e 9
    @Test
    void givenBadOrder_whenRetryIsBlocking_thenLagGrowsBehindIt() throws Exception {
        Evidence evidence = Evidence.of("ep07", "retry-bloqueante");
        try (ConfigurableApplicationContext ignored = startApp("bloqueante")) {
            send("100", "250", "-5");
            await().atMost(Duration.ofSeconds(30)).until(() -> committed("pedidos-bloqueante") == 2);
            List<Long> lags = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                send(String.valueOf(i * 10));
                Thread.sleep(1000); // um pedido novo por segundo é o cenário
                long lag = lab.endOffsets("pedidos", 1).get(0) - committed("pedidos-bloqueante");
                lags.add(lag);
                evidence.line("t+%ds: offset do grupo %d, fim do log %d, lag %d", i, committed("pedidos-bloqueante"),
                        lab.endOffsets("pedidos", 1).get(0), lag);
            }
            evidence.line("o offset parou em 2, na mensagem -5, e os 5 pedidos bons esperam atrás dela");
            assertThat(lags).containsExactly(2L, 3L, 4L, 5L, 6L);
            // Depois da 30ª nova tentativa, o DefaultErrorHandler sem recuperador registra o erro e pula a mensagem
            long start = System.currentTimeMillis();
            await().atMost(Duration.ofSeconds(60)).until(() -> committed("pedidos-bloqueante") == 8);
            evidence.line("%d s depois, com as 30 tentativas esgotadas, o -5 foi pulado e os 5 pedidos bons passaram", (System.currentTimeMillis() - start) / 1000);
        }
    }

    // Falas 3, 4, 7, 8, 10, 11 e 13
    @Test
    void givenBadOrder_whenUsingRetryTopics_thenGoodOnesPassAndBadOneReachesDlt() throws Exception {
        Evidence evidence = Evidence.of("ep07", "retry-topic");
        try (ConfigurableApplicationContext ignored = startApp("retry-topic")) {
            evidence.line("tópicos que o Spring criou: %s", topics());
            assertThat(topics()).contains("pedidos-retry-1000", "pedidos-retry-2000", "pedidos-retry-4000", "pedidos-dlt");

            for (int round = 1; round <= 3; round++) {
                long expected = 4L * round;
                long start = System.currentTimeMillis();
                send("100", "250", "-5", "80");
                await().atMost(Duration.ofSeconds(10)).until(() -> committed("pedidos-retry-topic") == expected);
                evidence.line("rodada %d: o tópico principal ficou sem lag %d ms depois do envio: o 80 não esperou o -5",
                        round, System.currentTimeMillis() - start);
            }
            await().atMost(Duration.ofSeconds(40)).until(() -> lab.endOffsets("pedidos-dlt", 1).get(0) == 3);

            // Fala 8: a mensagem vai para o tópico de retry com um horário, e só é processada depois dele
            List<String> path = List.of("pedidos-retry-1000", "pedidos-retry-2000", "pedidos-retry-4000", "pedidos-dlt");
            for (int i = 0; i < path.size() - 1; i++) {
                List<ConsumerRecord<String, String>> received = lab.readAll(path.get(i));
                List<ConsumerRecord<String, String>> forwarded = lab.readAll(path.get(i + 1));
                assertThat(received).hasSize(3);
                List<Long> delays = new ArrayList<>();
                for (int j = 0; j < received.size(); j++) {
                    long due = new BigInteger(received.get(j).headers().lastHeader("retry_topic-backoff-timestamp").value()).longValue();
                    delays.add(forwarded.get(j).timestamp() - due);
                }
                evidence.line("%s recebeu %s; cada um falhou de novo e seguiu para %s, em ms depois do horário marcado: %s",
                        path.get(i), KafkaLab.values(received), path.get(i + 1), delays);
                assertThat(delays).allMatch(delay -> delay >= 0);
            }

            send("5");
            await().atMost(Duration.ofSeconds(10)).until(() -> committed("pedidos-retry-topic") == 13);
            evidence.line("pedido corrigido (5) reenviado e processado");
        }
    }

    // Fala 14
    @Test
    void givenPermanentError_whenExceptionIsExcluded_thenSkipsRetryTopics() throws Exception {
        Evidence evidence = Evidence.of("ep07", "erro-permanente");
        try (ConfigurableApplicationContext ignored = startApp("permanente")) {
            List<Long> elapsed = new ArrayList<>();
            for (int round = 1; round <= 3; round++) {
                long expected = round;
                send("-5");
                await().atMost(Duration.ofSeconds(20)).until(() -> lab.endOffsets("pedidos-dlt", 1).get(0) == expected);
                elapsed.add(lab.readAll("pedidos-dlt").getLast().timestamp() - lab.readAll("pedidos").getLast().timestamp());
            }
            evidence.line("com exclude = IllegalArgumentException, três envios do -5 chegaram na DLT em %s ms", elapsed);
            for (String topic : topics().stream().filter(t -> t.contains("-retry-")).toList()) {
                evidence.line("%s: %d mensagens", topic, lab.endOffsets(topic, 1).get(0));
                assertThat(lab.endOffsets(topic, 1)).containsEntry(0, 0L);
            }
            assertThat(elapsed).allMatch(ms -> ms < 1000);
        }
    }

    // Seção "Demo do ep. 7": quantas tentativas o DefaultErrorHandler faz sem argumento
    @Test
    void givenDefaultErrorHandler_whenNoBackOffIsGiven_thenDeliversTenTimesAndSkips() throws Exception {
        Evidence evidence = Evidence.of("ep07", "error-handler-padrao");
        send("100", "-5", "80");
        // Depois de cada falha o container volta o offset, e a leitura seguinte pode esperar a anterior, até fetch.max.wait.ms
        for (int round = 1; round <= 3; round++) {
            long withDefaultFetch = failUntilSkipped(evidence, round, 500);
            long withShortFetch = failUntilSkipped(evidence, round, 50);
            assertThat(withDefaultFetch).as("com 1 s de espera entre tentativas seriam 9 s").isLessThan(8000);
            assertThat(withShortFetch).isLessThan(withDefaultFetch / 2);
        }
    }

    /** Lê o tópico do começo com o DefaultErrorHandler sem argumento; devolve os ms entre a primeira e a última entrega do -5. */
    private long failUntilSkipped(Evidence evidence, int round, int fetchMaxWaitMs) {
        String group = "pedidos-padrao-" + fetchMaxWaitMs + "-" + round;
        List<Long> deliveries = new CopyOnWriteArrayList<>();
        List<String> processed = new CopyOnWriteArrayList<>();
        ContainerProperties properties = new ContainerProperties("pedidos");
        properties.setGroupId(group);
        properties.setMessageListener((MessageListener<String, String>) record -> {
            if (record.value().startsWith("-")) {
                deliveries.add(System.nanoTime());
                throw new IllegalStateException("valor inválido: " + record.value());
            }
            processed.add(record.value());
        });
        Map<String, Object> config = Map.of("bootstrap.servers", kafka.getBootstrapServers(), "auto.offset.reset", "earliest",
                "fetch.max.wait.ms", fetchMaxWaitMs,
                "key.deserializer", StringDeserializer.class, "value.deserializer", StringDeserializer.class);
        var container = new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<String, String>(config), properties);
        container.setCommonErrorHandler(new DefaultErrorHandler());
        container.start();
        try {
            await().atMost(Duration.ofSeconds(30)).until(() -> committed(group) == 3);
        } finally {
            container.stop();
        }
        long elapsedMs = (deliveries.getLast() - deliveries.getFirst()) / 1_000_000;
        evidence.line("rodada %d: DefaultErrorHandler sem argumento, fetch.max.wait.ms=%d: o -5 foi entregue %d vezes em %d ms e depois pulado; processados: %s",
                round, fetchMaxWaitMs, deliveries.size(), elapsedMs, processed);
        assertThat(deliveries).hasSize(10);
        assertThat(processed).containsExactly("100", "80");
        return elapsedMs;
    }

    // Fala 16
    @Test
    void givenShareGroupWithDlq_whenRecordIsRejected_thenItGoesToTheDlq() throws Exception {
        Evidence evidence = Evidence.of("ep07", "share-group-dlq");
        String group = "pedidos-share";
        try (Admin admin = lab.admin()) {
            var features = admin.describeFeatures().featureMetadata().get().finalizedFeatures();
            evidence.line("share.version num cluster 4.4 novo: %d", features.get("share.version").maxVersionLevel());
            admin.createTopics(List.of(new NewTopic("dlq.pedidos", 1, (short) 1)
                    .configs(Map.of("errors.deadletterqueue.group.enable", "true")))).all().get();
            ConfigResource resource = new ConfigResource(ConfigResource.Type.GROUP, group);
            admin.incrementalAlterConfigs(Map.of(resource, List.of(
                    set("share.auto.offset.reset", "earliest"),
                    set("errors.deadletterqueue.topic.name", "dlq.pedidos"),
                    set("errors.deadletterqueue.copy.record.enable", "true")))).all().get();
            // O alter volta antes de o broker aplicar: sem esperar, o describe ainda mostra os padrões
            await().atMost(Duration.ofSeconds(10)).until(() -> "dlq.pedidos".equals(
                    admin.describeConfigs(List.of(resource)).all().get().get(resource).get("errors.deadletterqueue.topic.name").value()));
            admin.describeConfigs(List.of(resource)).all().get().get(resource).entries().stream()
                    .filter(entry -> entry.name().contains("deadletter")).forEach(entry -> evidence.line("%s = %s", entry.name(), entry.value()));
        }
        send("100", "-5", "80");
        try (KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(Map.of(
                "bootstrap.servers", kafka.getBootstrapServers(), "group.id", group, "share.acknowledgement.mode", "explicit"),
                new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("pedidos"));
            List<String> accepted = new ArrayList<>();
            await().atMost(Duration.ofSeconds(40)).until(() -> {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                    boolean bad = record.value().startsWith("-");
                    consumer.acknowledge(record, bad ? AcknowledgeType.REJECT : AcknowledgeType.ACCEPT);
                    if (!bad) {
                        accepted.add(record.value());
                    }
                }
                consumer.commitSync();
                return lab.endOffsets("dlq.pedidos", 1).get(0) == 1;
            });
            ConsumerRecord<String, String> dead = lab.readAll("dlq.pedidos").getFirst();
            evidence.line("aceitos pelo consumidor: %s", accepted);
            evidence.line("na DLQ, sem código de publicação na aplicação: %s", dead.value());
            dead.headers().forEach(h -> evidence.line("  header %s = %s", h.key(), new String(h.value())));
            assertThat(accepted).containsExactly("100", "80");
            assertThat(dead.value()).isEqualTo("-5");
        }
    }

    private ConfigurableApplicationContext startApp(String profile) {
        ConfigurableApplicationContext context = new SpringApplicationBuilder(RetryApplication.class).profiles(profile)
                .run("--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers());
        // Todos os containers, inclusive os de retry e da DLT, com partição atribuída
        await().atMost(Duration.ofSeconds(40)).until(() -> context.getBean(KafkaListenerEndpointRegistry.class)
                .getAllListenerContainers().stream().map(MessageListenerContainer::getAssignedPartitions)
                .allMatch(partitions -> partitions != null && !partitions.isEmpty()));
        return context;
    }

    private void send(String... values) throws Exception {
        try (KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            for (String value : values) {
                producer.send(new ProducerRecord<>("pedidos", value)).get();
            }
        }
    }

    private long committed(String group) throws Exception {
        return lab.committed(group).getOrDefault(0, 0L);
    }

    private Set<String> topics() throws Exception {
        try (Admin admin = lab.admin()) {
            return new TreeSet<>(admin.listTopics().names().get());
        }
    }

    private static AlterConfigOp set(String name, String value) {
        return new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET);
    }
}
