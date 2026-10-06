package lab.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.*;

/** Failed records hop main -> retry -> dlq, with an attempt counter in a header. */
public class Main {
    static final String BOOT = "localhost:9092";
    static final int MAX_ATTEMPTS = 3;

    public static void main(String[] args) {
        String id = String.valueOf(System.nanoTime());
        String main = "orders-" + id, retry = main + ".retry", dlq = main + ".dlq";
        String ser = StringSerializer.class.getName(), de = StringDeserializer.class.getName();
        Properties pp = new Properties();
        pp.put("bootstrap.servers", BOOT);
        pp.put("key.serializer", ser);
        pp.put("value.serializer", ser);
        Properties cp = new Properties();
        cp.put("bootstrap.servers", BOOT);
        cp.put("group.id", "workers-" + id);
        cp.put("auto.offset.reset", "earliest");
        cp.put("key.deserializer", de);
        cp.put("value.deserializer", de);

        try (var producer = new KafkaProducer<String, String>(pp);
             var consumer = new KafkaConsumer<String, String>(cp)) {
            producer.send(new ProducerRecord<>(main, "o1", "ok"));
            producer.send(new ProducerRecord<>(main, "o2", "poison")); // always fails
            producer.flush();
            consumer.subscribe(List.of(main, retry));

            Set<String> processed = new TreeSet<>();
            List<String> dead = new ArrayList<>();
            long end = System.currentTimeMillis() + 30_000;
            while ((processed.isEmpty() || dead.isEmpty()) && System.currentTimeMillis() < end) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    int attempt = attempts(r);
                    try {
                        if (r.value().equals("poison")) throw new IllegalArgumentException("cannot parse");
                        processed.add(r.key());
                    } catch (Exception e) {
                        String target = attempt + 1 >= MAX_ATTEMPTS ? dlq : retry;
                        var out = new ProducerRecord<>(target, r.key(), r.value());
                        out.headers().add("attempt", String.valueOf(attempt + 1).getBytes(StandardCharsets.UTF_8));
                        out.headers().add("error", e.getMessage().getBytes(StandardCharsets.UTF_8));
                        producer.send(out);
                        System.out.println(r.key() + " attempt " + (attempt + 1) + " -> " + target);
                        if (target.equals(dlq)) dead.add(r.key());
                    }
                }
            }
            System.out.println("processed=" + processed + " dead-lettered=" + dead);
            if (!processed.equals(Set.of("o1")) || !dead.equals(List.of("o2")))
                throw new IllegalStateException("unexpected routing");
        }
    }

    static int attempts(ConsumerRecord<String, String> r) {
        Header h = r.headers().lastHeader("attempt");
        return h == null ? 0 : Integer.parseInt(new String(h.value(), StandardCharsets.UTF_8));
    }
}
