# dlq-retry-topics

A worker that routes failing records from a main topic to a retry topic and then a dead-letter topic, in `Main.java`.

## Goal

Show how a poison message is retried a bounded number of times and then parked, without blocking the healthy records behind it.

## Run it

```bash
docker compose up -d --wait
mvn -q compile exec:java
docker compose down -v
```

Expected output: `o2 attempt 1 -> orders-<id>.retry`, `o2 attempt 2 -> orders-<id>.retry`, `o2 attempt 3 -> orders-<id>.dlq`, then `processed=[o1] dead-lettered=[o2]`. The program throws if the routing differs.

Not run end to end: this folder needs Docker for the Kafka broker, which was not available when the README was written. The code was read and checked by hand.

## What it proves

- `Main.java` sends `o1` (value `ok`) and `o2` (value `poison`, which always throws) to a fresh topic; `o1` is processed on the first read.
- A failed record is re-sent with `attempt` and `error` headers, to the `.retry` topic until `MAX_ATTEMPTS` (3) is reached, then to the `.dlq` topic.
- One consumer subscribes to both the main and retry topics, so a retried record comes back through the same code path.

## Trade-offs

- There is no delay between attempts, so the retries here happen back to back; real retry tiers add a wait per topic.
- The producer send and the consumer offset commit are not transactional, so a crash can duplicate or lose a retry. See `transactions-exactly-once`.
- The dead-letter topic needs an owner: someone must watch it and replay or discard its records.
- Topics are created by auto-creation on first send, which is fine for a demo but not for production settings.

## When not to use it

- When a failure is transient and affects everything (a database outage), pause the consumer instead of moving every record to the DLQ.
- When ordering per key matters, because a record parked in retry lets later records for the same key overtake it.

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
