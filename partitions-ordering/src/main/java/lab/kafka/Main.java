package lab.kafka;

import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Order events for 3 orders are interleaved; per-key order must survive, global order need not. */
public class Main {
    static final String BOOT = "localhost:9092";

    public static void main(String[] args) throws Exception {
        String topic = "order-events-" + System.nanoTime();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", BOOT))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get();
        }
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOT);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true"); // keeps order across retries
        try (var producer = new KafkaProducer<String, String>(p)) {
            for (int seq = 0; seq < 10; seq++)
                for (String key : List.of("order-A", "order-B", "order-C"))
                    producer.send(new ProducerRecord<>(topic, key, String.valueOf(seq)));
            producer.flush();
        }

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOT);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "g-" + System.nanoTime());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Map<String, List<Integer>> seqs = new TreeMap<>();
        Map<String, Set<Integer>> parts = new TreeMap<>();
        try (var consumer = new KafkaConsumer<String, String>(c)) {
            consumer.subscribe(List.of(topic));
            long end = System.currentTimeMillis() + 30_000;
            int total = 0;
            while (total < 30 && System.currentTimeMillis() < end) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    seqs.computeIfAbsent(r.key(), k -> new ArrayList<>()).add(Integer.parseInt(r.value()));
                    parts.computeIfAbsent(r.key(), k -> new TreeSet<>()).add(r.partition());
                    total++;
                }
            }
            if (total != 30) throw new IllegalStateException("expected 30 records, got " + total);
        }
        seqs.forEach((k, v) -> {
            List<Integer> sorted = new ArrayList<>(v);
            Collections.sort(sorted);
            System.out.println(k + " partitions=" + parts.get(k) + " in-order=" + v.equals(sorted));
            if (!v.equals(sorted) || parts.get(k).size() != 1) throw new IllegalStateException(k);
        });
    }
}
