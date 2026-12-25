# compacted-topics

A producer and consumer that treat a compacted `order-status` topic as a key-value table, in `Main.java`.

## Goal

Show that a compacted topic keeps the latest value per key, and that a record with a null value (a tombstone) deletes the key from the table a consumer builds.

## Run it

```bash
docker compose up -d --wait
mvn -q compile exec:java
docker compose down -v
```

Expected output: `table={o1=SHIPPED, o3=CREATED}`. The program throws if the table differs.

Not run end to end: this folder needs Docker for the Kafka broker, which was not available when the README was written. The code was read and checked by hand.

## What it proves

- `Main.java` creates a one-partition topic with `cleanup.policy=compact` and short segment and retention settings (`segment.ms=1000`, `delete.retention.ms=1000`).
- Six records are sent: `o1` goes CREATED, PAID, SHIPPED, `o2` is CREATED and then deleted with a null value, and `o3` is CREATED.
- The consumer replays all six records from the start and applies them in order, giving two rows: `o1=SHIPPED` and `o3=CREATED`.

## Trade-offs

- The final table comes from the consumer applying records in order; the demo does not wait for the broker's log cleaner to run, so it does not show old records physically disappearing.
- Compaction is eventual: until the cleaner runs, older values for a key are still readable.
- Every key must be rewritten with its full state, since only the latest record survives.
- Tombstones are kept for `delete.retention.ms`; a consumer that is offline longer can miss a delete.

## When not to use it

- When you need history of each change, use a normal retention topic.
- When you need queries beyond lookup by key, load the topic into a database or use a Kafka Streams state store.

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
