package lab.kafka;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class Main {
    static final String TOPIC = "orders-avro";
    static final String SR = "http://localhost:8081";
    static final String V1 = """
        {"type":"record","name":"Order","fields":[
          {"name":"id","type":"string"},{"name":"amount","type":"double"}]}""";
    // Backward compatible: new field has a default.
    static final String V2_OK = """
        {"type":"record","name":"Order","fields":[
          {"name":"id","type":"string"},{"name":"amount","type":"double"},
          {"name":"currency","type":"string","default":"EUR"}]}""";
    // Breaking: new field without default, old data cannot be read.
    static final String V2_BAD = """
        {"type":"record","name":"Order","fields":[
          {"name":"id","type":"string"},{"name":"amount","type":"double"},
          {"name":"currency","type":"string"}]}""";

    public static void main(String[] args) throws Exception {
        SchemaRegistryClient sr = new CachedSchemaRegistryClient(SR, 10);
        String subject = TOPIC + "-value";
        sr.register(subject, new AvroSchema(V1));
        boolean ok = sr.testCompatibility(subject, new AvroSchema(V2_OK));
        boolean bad = sr.testCompatibility(subject, new AvroSchema(V2_BAD));
        System.out.println("compatible with default=" + ok + ", without default=" + bad);
        if (!ok || bad) throw new IllegalStateException("compatibility check behaved unexpectedly");

        Schema v1 = new Schema.Parser().parse(V1);
        GenericRecord order = new GenericData.Record(v1);
        order.put("id", "o-1");
        order.put("amount", 42.5);
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        p.put("schema.registry.url", SR);
        try (var producer = new KafkaProducer<String, Object>(p)) {
            producer.send(new ProducerRecord<>(TOPIC, "o-1", order)).get();
        }

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "avro-demo-" + System.nanoTime());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        c.put("schema.registry.url", SR);
        try (var consumer = new KafkaConsumer<String, GenericRecord>(c)) {
            consumer.subscribe(List.of(TOPIC));
            for (int i = 0; i < 10; i++) {
                for (var r : consumer.poll(Duration.ofSeconds(1))) {
                    System.out.println("consumed " + r.value());
                    return;
                }
            }
            throw new IllegalStateException("nothing consumed");
        }
    }
}
