package lab.kafka;

import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Revenue per customer: orders keyed by orderId with value "customer,amount" are re-keyed by
 * customer and summed. Runs in-process with TopologyTestDriver (no broker); the same Topology
 * can be handed to KafkaStreams against a real cluster.
 */
public class Main {
    static Topology topology() {
        StreamsBuilder b = new StreamsBuilder();
        b.stream("orders", Consumed.with(Serdes.String(), Serdes.String()))
            .map((orderId, v) -> {
                String[] f = v.split(",");
                return org.apache.kafka.streams.KeyValue.pair(f[0], Double.parseDouble(f[1]));
            })
            .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
            .reduce(Double::sum, Materialized.with(Serdes.String(), Serdes.Double()))
            .toStream()
            .to("revenue-by-customer", Produced.with(Serdes.String(), Serdes.Double()));
        return b.build();
    }

    public static void main(String[] args) {
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "revenue");
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        try (var driver = new TopologyTestDriver(topology(), p)) {
            var in = driver.createInputTopic("orders", new StringSerializer(), new StringSerializer());
            var out = driver.createOutputTopic("revenue-by-customer", new StringDeserializer(),
                Serdes.Double().deserializer());
            in.pipeInput("o1", "alice,10.0");
            in.pipeInput("o2", "bob,5.5");
            in.pipeInput("o3", "alice,2.5");
            Map<String, Double> table = out.readKeyValuesToMap();
            System.out.println("revenue=" + new java.util.TreeMap<>(table));
            if (!table.equals(Map.of("alice", 12.5, "bob", 5.5)))
                throw new IllegalStateException("unexpected aggregation");
        }
    }
}
