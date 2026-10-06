package lab.kafka;

import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** A compacted topic read as a table: latest value per key, null value (tombstone) deletes. */
public class Main {
    static final String BOOT = "localhost:9092";

    public static void main(String[] args) throws Exception {
        String topic = "order-status-" + System.nanoTime();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", BOOT))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)
                .configs(Map.of("cleanup.policy", "compact", "min.cleanable.dirty.ratio", "0.01",
                                "segment.ms", "1000", "delete.retention.ms", "1000")))).all().get();
        }
        Properties p = new Properties();
        p.put("bootstrap.servers", BOOT);
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        try (var producer = new KafkaProducer<String, String>(p)) {
            for (String[] kv : new String[][] {
                    {"o1", "CREATED"}, {"o2", "CREATED"}, {"o1", "PAID"}, {"o3", "CREATED"},
                    {"o1", "SHIPPED"}, {"o2", null}}) // o2 is deleted by a tombstone
                producer.send(new ProducerRecord<>(topic, kv[0], kv[1]));
            producer.flush();
        }

        Properties c = new Properties();
        c.put("bootstrap.servers", BOOT);
        c.put("group.id", "table-" + System.nanoTime());
        c.put("auto.offset.reset", "earliest");
        c.put("key.deserializer", StringDeserializer.class.getName());
        c.put("value.deserializer", StringDeserializer.class.getName());
        Map<String, String> table = new TreeMap<>();
        try (var consumer = new KafkaConsumer<String, String>(c)) {
            consumer.subscribe(List.of(topic));
            int seen = 0;
            long end = System.currentTimeMillis() + 30_000;
            while (seen < 6 && System.currentTimeMillis() < end) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    seen++;
                    if (r.value() == null) table.remove(r.key()); else table.put(r.key(), r.value());
                }
            }
        }
        System.out.println("table=" + table);
        if (!table.equals(Map.of("o1", "SHIPPED", "o3", "CREATED")))
            throw new IllegalStateException("unexpected table state");
    }
}
