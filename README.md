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

## Repository layout

```text
msg-kafka-patterns/
├── producer-consumer-schema-registry/   Avro + Schema Registry (Kafka 3.8.0, Registry 7.7.1)
├── partitions-ordering/                 keys, partitions, per-key order
├── transactions-exactly-once/           transactional consume-transform-produce
├── dlq-retry-topics/                    retry topic and dead-letter topic
├── compacted-topics/                    compacted topic read as a table
├── kafka-streams/                       per-customer revenue, TopologyTestDriver
├── kafka-connect-cdc/                   Debezium source + file sink, verify.sh
└── flink-or-spark-streaming/            Flink event-time windows (no Spark version)
```

Each Maven folder has its own `pom.xml`, a single `src/main/java/lab/kafka/Main.java` and, when it needs a broker, a `compose.yaml`. There is no parent POM: build and run from inside the folder you want.

## Ports and cleanup

Every broker-backed folder publishes Kafka on `localhost:9092` (hard-coded as `BOOT` in `Main.java`), `producer-consumer-schema-registry` also uses `8081`, and `kafka-connect-cdc` uses `8083` for the Connect REST API. Because of the shared port, run one folder at a time and finish with `docker compose down -v` before starting the next.

## Which examples were run

| Verified by running the command | Written and read by hand (needs Docker) |
| --- | --- |
| `kafka-streams`, `flink-or-spark-streaming` | `producer-consumer-schema-registry`, `partitions-ordering`, `transactions-exactly-once`, `dlq-retry-topics`, `compacted-topics`, `kafka-connect-cdc` |

Each folder's README states this under "Run it".

## Troubleshooting

- **`Address already in use` on 9092, 8081 or 8083**: another example's stack is still up. Run `docker compose down -v` in that folder.
- **The program hangs or times out connecting**: `docker compose up -d --wait` must have returned successfully first; check `docker compose ps`.
- **Flink fails on Java 21 with an illegal-access error**: run it through `mvn -q compile exec:exec`, because `pom.xml` passes the needed `--add-opens` flags there and `exec:java` would not.
- **`verify.sh` prints `FAIL: change event not seen in sink`**: look at `docker compose logs connect` and `curl localhost:8083/connectors/orders-sink/status`.

## License

See [`LICENSE`](./LICENSE).
