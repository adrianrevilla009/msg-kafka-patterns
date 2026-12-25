# kafka-connect-cdc

Postgres row changes captured by a Debezium source connector and written to a file by a sink connector, driven by `verify.sh`.

## Goal

Show change data capture end to end with no application code: a Postgres table is streamed into Kafka and drained by a sink, with both connectors defined as JSON.

## Run it

```bash
./verify.sh
docker compose down -v
```

Expected output: `OK: snapshot rows and the new insert reached the sink`, followed by a line count of the sink file. With the two seed rows and the new insert, expect 3 lines.

Not run end to end: this folder needs Docker and pulls Kafka, Postgres and Debezium Connect images, which were not available when the README was written. The compose file, SQL and connector JSON were read and checked by hand. The `FileStreamSinkConnector` class is assumed to be on the Debezium image's plugin path; if it is not, the sink registration in `verify.sh` fails.

## What it proves

- `compose.yaml` starts Kafka, Postgres 16.4 with `wal_level=logical`, and Debezium Connect 2.7.3, with `init.sql` creating `orders` and inserting a `book` and a `pen`.
- `source.json` registers `PostgresConnector` with `pgoutput` on `public.orders`, publishing to `shop.public.orders` as JSON.
- `sink.json` drains that topic into `/tmp/orders-changes.jsonl` inside the Connect container. `verify.sh` inserts a `cable` row and polls the file for it for up to 60 seconds.

## Trade-offs

- A Debezium replication slot makes Postgres keep WAL while the connector is stopped or lagging, so a dead connector can fill the disk.
- Change events mirror the table structure, so consumers are coupled to the schema.
- The file sink is a stand-in for a real target; swap in a JDBC or object-store sink for real use.
- The Postgres password in the compose file and `source.json` is a throwaway value for a local container.

## When not to use it

- When the service can publish its own domain events, an outbox is a better contract than raw table changes.
- For small, infrequent syncs, a scheduled query is simpler than running Connect and a replication slot.

## Requirements

- Docker with Compose v2 and `curl`; no Java or Maven is needed
- Free port `8083` (Kafka Connect REST API) on the host

## Files

- `compose.yaml`: Kafka (`apache/kafka:3.8.0`), Postgres (`postgres:16.4`) and Debezium Connect (`quay.io/debezium/connect:2.7.3.Final`)
- `init.sql`: creates the `orders` table and the two seed rows
- `source.json`: Debezium `PostgresConnector` definition
- `sink.json`: `FileStreamSinkConnector` definition
- `verify.sh`: starts the stack, registers both connectors, inserts a row and polls the sink file

## Inspect it by hand

After `docker compose up -d --wait` and registering the connectors, `curl localhost:8083/connectors` lists them and `curl localhost:8083/connectors/orders-source/status` shows the state of the source.

## See also

- [Back to the repository overview](../README.md)

