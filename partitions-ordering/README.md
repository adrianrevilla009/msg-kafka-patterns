# partitions-ordering

A producer and consumer that interleave events for three orders over a three-partition topic, in `Main.java`.

## Goal

Show that Kafka orders records per partition, and that using the order id as the key keeps each order's events on one partition and in sequence even though global order is not guaranteed.

## Run it

```bash
docker compose up -d --wait
mvn -q compile exec:java
docker compose down -v
```

Expected output: one line per key, for example `order-A partitions=[1] in-order=true`, repeated for `order-B` and `order-C`. The partition numbers vary between runs.

Not run end to end: this folder needs Docker for the single-node Kafka broker, which was not available when the README was written. The code was read and checked by hand.

## What it proves

- `Main.java` creates a topic with 3 partitions and sends 10 events (sequence 0 to 9) for each of `order-A`, `order-B` and `order-C`, interleaved, for 30 records in total.
- Each key lands on exactly one partition, because the default partitioner hashes the key.
- Within a key, the consumer sees sequence numbers in ascending order. The program throws if a key spans partitions or arrives out of order.

## Trade-offs

- Order is only guaranteed per partition. Two keys that share a partition are ordered relative to each other only by accident.
- Changing the partition count later changes which partition a key maps to and breaks ordering for in-flight data.
- A hot key overloads one partition; the key choice trades ordering against balance.
- Idempotence is on (`enable.idempotence=true`), so producer retries do not reorder records.

## When not to use it

- When events are independent and order does not matter, use no key and let the producer spread records evenly.
- When you need one total order across all keys, a single partition is the only option, and it limits throughput.

## Requirements

- Java 21 and Maven 3.8 or newer
- Dependencies (declared in `pom.xml`): `kafka-clients` 3.8.0
- Docker with Compose v2; the stack exposes Kafka on `localhost:9092`

## Files

- `README.md`
- `compose.yaml`
- `pom.xml`
- `src/main/java/lab/kafka/Main.java`

## See also

- [Back to the repository overview](../README.md)
