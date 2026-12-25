# flink-or-spark-streaming

An Apache Flink job that sums revenue per SKU in five-second event-time windows, on an in-memory stream, in `Main.java`.

## Goal

Show Flink's event-time windowing with watermarks on a local mini cluster, so you can see how records fall into windows before connecting a real source.

## Run it

```bash
mvn -q compile exec:exec
```

Expected output: `window results={book=15.0=1, book=7.0=1, pen=1.0=1, pen=2.0=1}`. The program throws if the window sums differ. Maven may print SLF4J warnings before it.

This was run: the command above printed the line shown. The input is five hard-coded orders; it does not read from Kafka. Only Flink was built, there is no Spark version.

## What it proves

- Orders carry their own timestamps (`ts` in milliseconds), and `forMonotonousTimestamps` turns them into watermarks, so windows close on event time and not on the wall clock.
- With a five-second tumbling window per SKU, `book` at 1 s and 4 s sums to 15.0, `book` at 6 s falls in the next window as 7.0, and `pen` gives 2.0 and 1.0 in separate windows.
- `Order` is a public POJO, so Flink uses its POJO serializer and not Kryo. `pom.xml` passes `--add-opens` flags so Flink runs on Java 21.

## Trade-offs

- The source is `env.fromData(...)`, which is bounded; a `KafkaSource` from `flink-connector-kafka` would be needed to read an orders topic, and it is not included.
- Monotonous watermarks assume timestamps never go backwards; real streams need bounded out-of-orderness and a lateness policy.
- The job runs with parallelism 1 in one JVM, so it says nothing about state size, checkpoints or recovery.

## When not to use it

- When the processing fits a Kafka Streams topology and you do not want to run a separate cluster, see `kafka-streams`.
- When you need a durable production job, this single-process setup has no checkpointing or deployment configuration.

## Requirements

- Java 21 and Maven 3.8 or newer
- Dependencies (declared in `pom.xml`): `flink-streaming-java` and `flink-clients` 1.20.0
- No Docker or broker needed

## Files

- `README.md`
- `pom.xml`
- `src/main/java/lab/kafka/Main.java`

## See also

- [Back to the repository overview](../README.md)
