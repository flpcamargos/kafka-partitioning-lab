package com.partitioninglab.series.scaling;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Consumidor lento dos episódios 4 e 9: uma thread, uma mensagem por vez, commit depois de cada uma.
 * Só depende do kafka-clients, para rodar dentro da imagem do Kafka (serviço consumidor do compose.cluster.yaml).
 */
public final class SlowConsumer {

    private SlowConsumer() {
    }

    public static void main(String[] args) throws InterruptedException {
        Map<String, String> env = System.getenv();
        long processingMs = Long.parseLong(env.getOrDefault("PROCESSING_MS", "500"));
        String clientId = env.getOrDefault("HOSTNAME", "consumidor");
        Map<String, Object> config = new HashMap<>();
        config.put("bootstrap.servers", env.getOrDefault("BOOTSTRAP_SERVERS", "broker-1:9092"));
        config.put("group.id", env.getOrDefault("GROUP_ID", "extrato"));
        config.put("client.id", clientId);
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", false);
        config.put("max.poll.records", 1);

        KafkaConsumer<String, String> consumer =
                new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        Thread main = Thread.currentThread();
        // docker stop: sai do grupo na hora, em vez de segurar as partições até o session timeout
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                main.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        try (consumer) {
            consumer.subscribe(List.of(env.getOrDefault("TOPIC", "pagamentos")));
            while (true) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
                    Thread.sleep(processingMs);
                    consumer.commitSync();
                    System.out.printf("%s partição %d offset %d%n", clientId, record.partition(), record.offset());
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException e) {
            System.out.println(clientId + " saindo do grupo");
        }
    }
}
