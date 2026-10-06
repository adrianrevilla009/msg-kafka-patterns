# msg-kafka-patterns

Eight small Kafka examples built around a shared Orders domain: schemas, ordering, transactions, retries, compaction, stream processing, change data capture and a Flink job. Each folder runs on its own, so you can see how one pattern is wired without reading a framework.

## What is inside

| Folder | What it shows | Run |
| --- | --- | --- |
| [`producer-consumer-schema-registry`](./producer-consumer-schema-registry) | Avro with Schema Registry; a compatible and a breaking schema change are tested before use | `docker compose up -d --wait`, then `mvn -q compile exec:java` |
| [`partitions-ordering`](./partitions-ordering) | Records with the same key stay on one partition and in order | `docker compose up -d --wait`, then `mvn -q compile exec:java` |
| [`transactions-exactly-once`](./transactions-exactly-once) | Consume-transform-produce in a transaction; an aborted attempt is invisible to `read_committed` readers | `docker compose up -d --wait`, then `mvn -q compile exec:java` |
| [`dlq-retry-topics`](./dlq-retry-topics) | Failed records move from the main topic to a retry topic and then a dead-letter topic | `docker compose up -d --wait`, then `mvn -q compile exec:java` |
| [`compacted-topics`](./compacted-topics) | A compacted topic read as a table, with a tombstone delete | `docker compose up -d --wait`, then `mvn -q compile exec:java` |
| [`kafka-streams`](./kafka-streams) | Revenue per customer, re-keyed and summed, tested in-process with `TopologyTestDriver` | `mvn -q compile exec:java` |
| [`kafka-connect-cdc`](./kafka-connect-cdc) | Debezium Postgres source and a file sink through Kafka Connect | `./verify.sh` |
| [`flink-or-spark-streaming`](./flink-or-spark-streaming) | Flink event-time tumbling-window revenue per SKU on a local mini cluster | `mvn -q compile exec:exec` |

## Prerequisites

- Java 21 and Maven 3.8 or newer
- Docker with Compose v2 (every folder except `kafka-streams` and `flink-or-spark-streaming`)
- `curl` (used by `kafka-connect-cdc/verify.sh`)

## How to read it

Start with `partitions-ordering`, which is the shortest broker-backed example, then `transactions-exactly-once` and `dlq-retry-topics`. `kafka-streams` and `flink-or-spark-streaming` need no broker, so they run anywhere Java does.
