# querious-nats

NATS and NATS JetStream streaming source (`NatsSourceTable`) and sink (`NatsSink`) connectors for Querious, powered by `jgaskins/nats`—providing the Crystal equivalent of Arroyo's NATS/JetStream streaming connector for continuous SQL ingestion and output.

## Features

- **Core NATS & JetStream sources (`Connectors::NatsSourceTable`):** Streams messages from NATS subjects (with optional queue groups) or durable JetStream consumers (`jetstream: true`, `auto_ack`) as an unbounded `TableProvider`.
- **Fast zero-allocation JSON & Debezium CDC decoding:** Uses `FastNatsJsonDecoder` and `NatsMessageAdapter` (`PayloadFormat::Json` or Debezium CDC) to decode incoming payloads directly into `Querious::Columnar::RecordBatch`es.
- **Projection & limit pushdown (`NatsScanExec`):** Decodes only projected columns and cleanly unsubscribes on cancellation or `LIMIT` completion.
- **Streaming `NatsSink`:** Publishes query output `RecordBatchStream`s to NATS subjects either row-by-row or in batched payloads (`batch_mode: true`).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-nats:
    github: querious-cr/nats
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `querious-connectors` and TLS NATS connections).

## Quick Example

```crystal
require "querious-nats"

nats = NATS::Client.new(URI.parse("nats://127.0.0.1:4222"))
schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("event", Querious::Columnar::DataType.utf8_view, nullable: false),
])

session = Querious::Session.new
session.register_table("clicks", Querious::Connectors::NatsSourceTable.new(nats, "events.clicks", schema))

sink = Querious::Connectors::NatsSink.new(nats, "events.clicks.filtered")
plan = session.sql("SELECT id, event FROM clicks WHERE event = 'purchase'")
sink.write_stream(session.execute_stream(plan))
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
