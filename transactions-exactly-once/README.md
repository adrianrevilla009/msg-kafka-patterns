# transactions-exactly-once

A consume-transform-produce loop that uppercases order messages inside Kafka transactions, in `Main.java`.

## Goal

Show how a transactional producer commits output records and consumer offsets together, so a failed attempt leaves no visible output and the retry does not produce duplicates.

## Run it

```bash
docker compose up -d --wait
mvn -q compile exec:java
docker compose down -v
```

Expected output: `committed outputs=5 [ORDER-1, ORDER-2, ORDER-3, ORDER-4, ORDER-5]`. The order of the values can differ. The program throws unless exactly 5 unique values are visible.

Not run end to end: this folder needs Docker for the Kafka broker, which was not available when the README was written. The code was read and checked by hand.

## What it proves

- Five orders are seeded into a fresh input topic, then read with `isolation.level=read_committed`.
- On the first attempt `Main.java` writes the transformed records and aborts the transaction, then seeks the consumer back to the start. Nothing from that attempt is seen by the final `read_committed` check.
- On the next attempt `sendOffsetsToTransaction` and `commitTransaction` publish the outputs and the offsets atomically, giving 5 unique outputs rather than 10.

## Trade-offs

- Exactly-once holds only inside Kafka: reads, writes and offsets. A call to a database or HTTP service in the loop is not covered.
- Transactions add latency, and consumers must use `read_committed` to benefit.
- The compose file sets the transaction log replication factor to 1, which is only suitable for a single-broker demo.
- The crash is simulated with an explicit abort, not a real process kill, so zombie fencing is not exercised.

## When not to use it

- When the consumer's work is idempotent (for example an upsert by key), at-least-once delivery with a deduplicating write is simpler and cheaper.
- When the output goes to an external system, use an outbox or an idempotent sink instead.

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
