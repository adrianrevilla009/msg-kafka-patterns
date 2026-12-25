# kafka-streams

A Kafka Streams topology that sums order revenue per customer, run in-process by `TopologyTestDriver` in `Main.java`.

## Goal

Show a stateful Kafka Streams aggregation (re-key, group, reduce) that you can run and check without a broker.

## Run it

```bash
mvn -q compile exec:java
```

Expected output: `revenue={alice=12.5, bob=5.5}`. The program throws if the sums differ. Maven may print SLF4J warnings before it.

This was run: the command above printed the line shown. It uses `TopologyTestDriver`, so no broker is involved and the topology has not been run through `KafkaStreams` against a real cluster.

## What it proves

- `Main.topology()` reads `orders` (key order id, value `customer,amount`), re-keys each record by customer, and keeps a running sum with `groupByKey().reduce(Double::sum)`.
- The input `o1=alice,10.0`, `o2=bob,5.5`, `o3=alice,2.5` produces `alice=12.5` and `bob=5.5` on the `revenue-by-customer` topic.
- The topology is a plain `Topology` object, so the same code can be passed to `KafkaStreams` with a real `bootstrap.servers`.

## Trade-offs

- `TopologyTestDriver` is fast and deterministic, but it does not exercise rebalancing, repartition topics or real serialization over the network.
- Re-keying by customer creates a repartition topic in a real cluster, which adds latency and storage.
- Summing `double` values is fine for a demo; money should use a decimal or integer cents.
- There are no windows, so state grows with the number of customers.

## When not to use it

- When the logic is a simple stateless transform, a plain consumer and producer is less to operate.
- When the team already runs Flink or Spark for stream processing, a second engine adds overhead.

## Requirements

- Java 21 and Maven 3.8 or newer
- Dependencies (declared in `pom.xml`): `kafka-streams` and `kafka-streams-test-utils` 3.8.0
- No Docker or broker needed

## Files

- `README.md`
- `pom.xml`
- `src/main/java/lab/kafka/Main.java`

## See also

- [Back to the repository overview](../README.md)
