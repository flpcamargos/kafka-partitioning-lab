package com.partitioninglab.series;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ep. 8: dual write e Outbox com Postgres e Kafka reais. A "queda" do serviço ou do relay é o código parar no
 * ponto da falha; a queda do Kafka é real (docker pause). O CDC com Debezium está em scripts/series/ep08-cdc.sh.
 */
@Testcontainers(disabledWithoutDocker = true)
class Ep08OutboxTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(KafkaLab.IMAGE)
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17")
            .withCommand("postgres", "-c", "wal_level=logical");

    private static KafkaLab lab;
    private String topic;

    @BeforeAll
    static void connect() {
        lab = new KafkaLab(KAFKA);
    }

    @BeforeEach
    void createTables() throws Exception {
        topic = lab.topic("pedidos-ep8", 1);
        try (Connection db = db()) {
            execute(db, "DROP TABLE IF EXISTS pedidos, outbox, processados, saldo");
            execute(db, "CREATE TABLE pedidos (id text PRIMARY KEY, valor int NOT NULL)");
            execute(db, "CREATE TABLE outbox (seq bigserial, id uuid PRIMARY KEY, aggregateid text, payload text, publicado boolean DEFAULT false)");
            execute(db, "CREATE TABLE processados (id uuid PRIMARY KEY)");
            execute(db, "CREATE TABLE saldo (total int NOT NULL)");
            execute(db, "INSERT INTO saldo VALUES (0)");
        }
    }

    // Falas 2 e 3
    @Test
    void givenDualWrite_whenServiceStopsBetweenTheTwoWrites_thenDatabaseAndKafkaDisagree() throws Exception {
        Evidence evidence = Evidence.of("ep08", "dual-write");
        try (Connection db = db(); KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            db.setAutoCommit(false);
            execute(db, "INSERT INTO pedidos VALUES ('p-1', 100)");
            db.commit();
            // cai aqui: o send do p-1 nunca acontece

            execute(db, "INSERT INTO pedidos VALUES ('p-2', 250)");
            producer.send(new ProducerRecord<>(topic, "p-2", "PedidoCriado p-2")).get();
            db.rollback(); // o commit falha depois de publicar
        }
        List<String> inDatabase = column("SELECT id FROM pedidos ORDER BY id");
        List<String> inKafka = lab.readAll(topic).stream().map(ConsumerRecord::key).toList();
        evidence.line("no banco: %s", inDatabase);
        evidence.line("no Kafka: %s", inKafka);
        evidence.line("p-1 existe e ninguém ficou sabendo; p-2 foi anunciado e não existe");
        assertThat(inDatabase).containsExactly("p-1");
        assertThat(inKafka).containsExactly("p-2");
    }

    // Falas 5, 6, 12 e 16
    @Test
    void givenOutbox_whenKafkaIsDown_thenEventWaitsInTheTableAndIsPublishedLater() throws Exception {
        Evidence evidence = Evidence.of("ep08", "outbox-kafka-fora");
        try (Connection db = db()) {
            var docker = DockerClientFactory.instance().client();
            docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
            try {
                createOrder(db, "p-1", 100);
                evidence.line("Kafka pausado: pedido p-1 gravado, outbox pendente: %s", pending());
                Map<String, Object> shortTimeouts = Map.of("max.block.ms", 2000, "request.timeout.ms", 1000, "delivery.timeout.ms", 2000);
                assertThatThrownBy(() -> relay(db, shortTimeouts, false)).isInstanceOf(ExecutionException.class)
                        .satisfies(e -> evidence.line("relay com o Kafka fora: %s", e.getCause().getClass().getSimpleName()));
                assertThat(pending()).containsExactly("p-1");
            } finally {
                docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
            }
            relay(db, Map.of(), false);
            evidence.line("Kafka de volta, relay rodou: pendentes %s, no tópico %s", pending(), KafkaLab.values(lab.readAll(topic)));
            assertThat(pending()).isEmpty();
            assertThat(lab.readAll(topic)).extracting(ConsumerRecord::key).contains("p-1");

            db.setAutoCommit(false);
            execute(db, "INSERT INTO pedidos VALUES ('p-2', 50)");
            execute(db, "INSERT INTO outbox (id, aggregateid, payload) VALUES (gen_random_uuid(), 'p-2', '50')");
            db.rollback();
            db.setAutoCommit(true);
            evidence.line("rollback do p-2: pedidos %s, outbox pendente %s", column("SELECT id FROM pedidos"), pending());
            assertThat(pending()).isEmpty();
        }
    }

    // Falas 10, 11 e 16
    @Test
    void givenRelayStopsBeforeMarking_whenItRunsAgain_thenEventIsTwiceInTheLogAndOnceInTheResult() throws Exception {
        Evidence evidence = Evidence.of("ep08", "relay-duplicado");
        try (Connection db = db()) {
            createOrder(db, "p-1", 100);
            relay(db, Map.of(), true);
            relay(db, Map.of(), false);
            List<ConsumerRecord<String, String>> records = lab.readAll(topic);
            records.forEach(r -> evidence.line("offset %d, chave %s, valor %s, header id %s", r.offset(), r.key(), r.value(), header(r, "id")));
            assertThat(records).hasSize(2).extracting(r -> header(r, "id")).containsOnly(header(records.getFirst(), "id"));

            int naive = records.stream().mapToInt(r -> Integer.parseInt(r.value())).sum();
            for (ConsumerRecord<String, String> record : records) {
                db.setAutoCommit(false);
                // id e efeito na mesma transação: ou os dois ficam, ou nenhum
                int isNew = execute(db, "INSERT INTO processados VALUES ('" + header(record, "id") + "') ON CONFLICT DO NOTHING");
                if (isNew == 1) {
                    execute(db, "UPDATE saldo SET total = total + " + record.value());
                }
                db.commit();
                evidence.line("offset %d: %s", record.offset(), isNew == 1 ? "aplicado" : "id repetido, descartado");
            }
            String total = column("SELECT total FROM saldo").getFirst();
            evidence.line("saldo com dedupe pelo id: %s; sem dedupe seria %d", total, naive);
            assertThat(total).isEqualTo("100");
            assertThat(naive).isEqualTo(200);
        }
    }

    // Fala 8
    @Test
    void givenParallelTransactions_whenPolling_thenTableOrderIsNotCommitOrder() throws Exception {
        Evidence evidence = Evidence.of("ep08", "polling-ordem");
        try (Connection slow = db(); Connection fast = db()) {
            slow.setAutoCommit(false);
            insertEvent(slow, "A");
            insertEvent(fast, "B");
            List<String> firstPoll = column("SELECT seq || ':' || aggregateid FROM outbox WHERE seq > 0 ORDER BY seq");
            evidence.line("A inseriu primeiro e ainda não commitou; B inseriu depois e commitou");
            evidence.line("1a consulta (seq > 0): %s", firstPoll);
            slow.commit();
            long watermark = Long.parseLong(firstPoll.getLast().split(":")[0]);
            List<String> secondPoll = column("SELECT seq || ':' || aggregateid FROM outbox WHERE seq > " + watermark + " ORDER BY seq");
            evidence.line("A commitou. 2a consulta (seq > %d): %s", watermark, secondPoll);
            evidence.line("a tabela inteira por seq: %s", column("SELECT seq || ':' || aggregateid FROM outbox ORDER BY seq"));
            evidence.line("ordem da tabela A, B; ordem do commit B, A; e quem guarda só o último seq nunca publica o A");
            assertThat(firstPoll).containsExactly("2:B");
            assertThat(secondPoll).isEmpty();
            // Com coluna publicado, o A não se perde, mas sai depois do B
            assertThat(column("SELECT aggregateid FROM outbox WHERE aggregateid <> 'B' AND NOT publicado")).containsExactly("A");
        }
    }

    // Falas 17 e 18
    @Test
    void givenEventsWrittenToTheWal_whenTheyAreRedelivered_thenLsnWatermarkDropsThem() throws Exception {
        Evidence evidence = Evidence.of("ep08", "wal-marca-dagua");
        try (Connection db = db(); KafkaProducer<String, String> producer = lab.producer(Map.of())) {
            execute(db, "SELECT pg_create_logical_replication_slot('relay', 'test_decoding')");
            for (String id : List.of("p-1", "p-2", "p-3")) {
                db.setAutoCommit(false);
                execute(db, "INSERT INTO pedidos VALUES ('" + id + "', 10)");
                execute(db, "SELECT pg_logical_emit_message(true, 'outbox', '" + id + "')");
                db.commit();
            }
            db.setAutoCommit(true);
            evidence.line("linhas na tabela outbox: %s", column("SELECT count(*) FROM outbox").getFirst());
            // peek não avança o slot: ler duas vezes é o relay que publicou e caiu antes de confirmar a posição
            for (int attempt = 1; attempt <= 2; attempt++) {
                for (String row : column("SELECT lsn || '|' || data FROM pg_logical_slot_peek_changes('relay', NULL, NULL) WHERE data LIKE 'message:%'")) {
                    String payload = row.substring(row.indexOf("content:") + "content:".length());
                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, payload, "PedidoCriado " + payload);
                    record.headers().add("lsn", row.substring(0, row.indexOf('|')).getBytes(StandardCharsets.UTF_8));
                    producer.send(record).get();
                }
            }
            long watermark = 0;
            List<String> applied = new ArrayList<>();
            for (ConsumerRecord<String, String> record : lab.readAll(topic)) {
                String text = header(record, "lsn");
                long lsn = lsn(text);
                boolean isNew = lsn > watermark;
                evidence.line("offset %d, %s, lsn %s: %s", record.offset(), record.key(), text, isNew ? "aplicado" : "abaixo da marca, descartado");
                if (isNew) {
                    watermark = lsn;
                    applied.add(record.key());
                }
            }
            assertThat(applied).containsExactly("p-1", "p-2", "p-3");
            assertThat(lab.endOffsets(topic, 1)).containsEntry(0, 6L);
        }
    }

    private static Connection db() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static void createOrder(Connection db, String id, int value) throws SQLException {
        db.setAutoCommit(false);
        execute(db, "INSERT INTO pedidos VALUES ('" + id + "', " + value + ")");
        execute(db, "INSERT INTO outbox (id, aggregateid, payload) VALUES (gen_random_uuid(), '" + id + "', '" + value + "')");
        db.commit();
        db.setAutoCommit(true);
    }

    private static void insertEvent(Connection db, String aggregate) throws SQLException {
        execute(db, "INSERT INTO outbox (id, aggregateid, payload) VALUES (gen_random_uuid(), '" + aggregate + "', '" + aggregate + "')");
    }

    /** Uma passada do polling publisher. {@code stopBeforeMarking}: caiu depois de publicar, antes de registrar. */
    private void relay(Connection db, Map<String, Object> overrides, boolean stopBeforeMarking) throws Exception {
        try (KafkaProducer<String, String> producer = lab.producer(overrides); Statement statement = db.createStatement();
             ResultSet rows = statement.executeQuery("SELECT id, aggregateid, payload FROM outbox WHERE NOT publicado ORDER BY seq")) {
            while (rows.next()) {
                UUID id = rows.getObject("id", UUID.class);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, rows.getString("aggregateid"), rows.getString("payload"));
                record.headers().add("id", id.toString().getBytes(StandardCharsets.UTF_8));
                producer.send(record).get();
                if (stopBeforeMarking) {
                    return;
                }
                execute(db, "UPDATE outbox SET publicado = true WHERE id = '" + id + "'");
            }
        }
    }

    private static List<String> pending() throws SQLException {
        return column("SELECT aggregateid FROM outbox WHERE NOT publicado ORDER BY seq");
    }

    private static List<String> column(String sql) throws SQLException {
        List<String> values = new ArrayList<>();
        try (Connection db = db(); Statement statement = db.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
            while (rows.next()) {
                values.add(rows.getString(1));
            }
        }
        return values;
    }

    private static int execute(Connection db, String sql) throws SQLException {
        try (Statement statement = db.createStatement()) {
            statement.execute(sql);
            return statement.getUpdateCount();
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    /** LSN do Postgres: dois números hexadecimais de 32 bits. */
    private static long lsn(String text) {
        String[] parts = text.split("/");
        return (Long.parseLong(parts[0], 16) << 32) | Long.parseLong(parts[1], 16);
    }
}
