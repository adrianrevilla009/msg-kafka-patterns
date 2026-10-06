package lab.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * Event-time tumbling-window revenue per SKU, on an in-memory stream with a local mini cluster.
 * Swap fromData(...) for a KafkaSource (flink-connector-kafka) to read an orders topic.
 */
public class Main {
    /** A public POJO (not a record) so Flink's POJO serializer handles it instead of Kryo. */
    public static class Order {
        public String sku;
        public double amount;
        public long ts;
        public Order() {}
        Order(String sku, double amount, long ts) { this.sku = sku; this.amount = amount; this.ts = ts; }
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Order> orders = env.fromData(
            new Order("book", 10, 1_000), new Order("pen", 2, 2_000), new Order("book", 5, 4_000),
            new Order("book", 7, 6_000), // lands in the next 5s window
            new Order("pen", 1, 11_000))
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<Order>forMonotonousTimestamps().withTimestampAssigner((o, t) -> o.ts));

        List<String> results = new ArrayList<>();
        orders.map(o -> Tuple2.of(o.sku, o.amount))
            .returns(org.apache.flink.api.common.typeinfo.Types.TUPLE(
                org.apache.flink.api.common.typeinfo.Types.STRING,
                org.apache.flink.api.common.typeinfo.Types.DOUBLE))
            .keyBy(t -> t.f0)
            .window(TumblingEventTimeWindows.of(Time.seconds(5)))
            .sum(1)
            .executeAndCollect()
            .forEachRemaining(t -> results.add(t.f0 + "=" + t.f1));

        Map<String, Integer> counts = new TreeMap<>();
        results.forEach(r -> counts.merge(r, 1, Integer::sum));
        System.out.println("window results=" + new TreeMap<>(counts));
        if (!counts.equals(Map.of("book=15.0", 1, "pen=2.0", 1, "book=7.0", 1, "pen=1.0", 1)))
            throw new IllegalStateException("unexpected window sums");
    }
}
