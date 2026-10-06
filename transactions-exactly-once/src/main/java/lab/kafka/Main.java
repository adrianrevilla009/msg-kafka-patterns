package lab.kafka;

import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

/** Consume-transform-produce in one transaction; an aborted attempt is invisible to read_committed. */
public class Main {
    static final String BOOT = "localhost:9092";

    static Properties props(String... kv) {
        Properties p = new Properties();
        p.put("bootstrap.servers", BOOT);
        for (int i = 0; i < kv.length; i += 2) p.put(kv[i], kv[i + 1]);
        return p;
    }

    public static void main(String[] args) {
        String id = String.valueOf(System.nanoTime());
        String in = "orders-in-" + id, out = "orders-validated-" + id;
        String ser = StringSerializer.class.getName(), de = StringDeserializer.class.getName();

        try (var seed = new KafkaProducer<String, String>(props("key.serializer", ser, "value.serializer", ser))) {
            for (int i = 1; i <= 5; i++) seed.send(new ProducerRecord<>(in, "o" + i, "order-" + i));
            seed.flush();
        }

        var consumer = new KafkaConsumer<String, String>(props(
            "group.id", "tx-" + id, "enable.auto.commit", "false", "auto.offset.reset", "earliest",
            "isolation.level", "read_committed", "key.deserializer", de, "value.deserializer", de));
        var producer = new KafkaProducer<String, String>(props(
            "transactional.id", "tx-app-" + id, "key.serializer", ser, "value.serializer", ser));
        consumer.subscribe(List.of(in));
        producer.initTransactions();

        int attempt = 0, done = 0;
        long end = System.currentTimeMillis() + 30_000;
        while (done < 5 && System.currentTimeMillis() < end) {
            ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
            if (recs.isEmpty()) continue;
            producer.beginTransaction();
            Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
            for (var r : recs) {
                producer.send(new ProducerRecord<>(out, r.key(), r.value().toUpperCase()));
                offsets.put(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1));
            }
            if (attempt++ == 0) { // simulate a crash mid-batch: output is discarded, input is re-read
                producer.abortTransaction();
                consumer.seekToBeginning(consumer.assignment());
                continue;
            }
            producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
            producer.commitTransaction();
            done += recs.count();
        }
        producer.close();
        consumer.close();

        try (var check = new KafkaConsumer<String, String>(props("group.id", "check-" + id,
                "auto.offset.reset", "earliest", "isolation.level", "read_committed",
                "key.deserializer", de, "value.deserializer", de))) {
            check.subscribe(List.of(out));
            List<String> seen = new ArrayList<>();
            long stop = System.currentTimeMillis() + 15_000;
            while (seen.size() < 5 && System.currentTimeMillis() < stop)
                check.poll(Duration.ofMillis(500)).forEach(r -> seen.add(r.value()));
            System.out.println("committed outputs=" + seen.size() + " " + seen);
            if (seen.size() != 5 || new HashSet<>(seen).size() != 5)
                throw new IllegalStateException("expected exactly 5 unique outputs");
        }
    }
}
