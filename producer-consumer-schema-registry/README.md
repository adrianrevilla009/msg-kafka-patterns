# producer-consumer-schema-registry

An Avro producer and consumer for an `orders-avro` topic, with Schema Registry compatibility checks, in `Main.java`.

## Goal

Show that Schema Registry can tell you, before you deploy, whether a new Avro schema is safe for existing data, and that the Confluent serializers carry the schema id with each record.

## Run it

```bash
docker compose up -d --wait
mvn -q compile exec:java
docker compose down -v
```

Expected output: `compatible with default=true, without default=false`, then `consumed {"id": "o-1", "amount": 42.5}`. The program throws if either check behaves differently.

Not run end to end: this folder needs Docker (Kafka plus Schema Registry), which was not available when the README was written. The code and compose file were read and checked by hand, and the output above is what `Main.java` is written to print.

## What it proves

- `compose.yaml` starts a single-node KRaft Kafka (`apache/kafka:3.8.0`) and Schema Registry 7.7.1 on port 8081.
- Version 1 of the `Order` schema is registered under `orders-avro-value`. Adding a `currency` field with a default (`V2_OK`) passes `testCompatibility`; adding it without a default (`V2_BAD`) fails.
- A record produced with `KafkaAvroSerializer` is read back through `KafkaAvroDeserializer` as a `GenericRecord`.

## Trade-offs

- The default compatibility mode is BACKWARD, so the check only protects consumers on the new schema reading old data; stricter modes need a subject-level setting.
- Registering the schema from the application, as `Main.java` does, is convenient here but is usually a CI step in real deployments.
- `GenericRecord` avoids code generation but gives no compile-time field checks.

## When not to use it

- When all producers and consumers ship together and nothing is stored long term, plain JSON with a version field is simpler.
- When you need non-Avro formats, use the Registry's Protobuf or JSON Schema serializers instead of this setup.

## Requirements

- Java 21 and Maven 3.8 or newer
- Dependencies (declared in `pom.xml`): `kafka-clients` 3.8.0, `kafka-avro-serializer` 7.7.1, `avro` 1.11.3
- Docker with Compose v2; the stack exposes Kafka on `localhost:9092`, Schema Registry on `localhost:8081`

## Files

- `README.md`
- `compose.yaml`
- `pom.xml`
- `src/main/java/lab/kafka/Main.java`

## See also

- [Back to the repository overview](../README.md)
