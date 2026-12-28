# colonnade-nats

NATS and NATS JetStream streaming source (`NatsSourceTable`) and sink (`NatsSink`) connectors for [Colonnade](https://github.com/colonnade-cr/colonnade), powered by [`jgaskins/nats`](https://github.com/jgaskins/nats)—providing the Crystal equivalent of Arroyo's NATS/JetStream streaming connector for continuous SQL ingestion and output.

## Features

- **Core NATS & JetStream sources (`Connectors::NatsSourceTable`):** Streams messages from NATS subjects (with optional queue groups) or durable JetStream consumers (`jetstream: true`, `jetstream_consumer`, `auto_ack`) as an unbounded `TableProvider`.
- **Fast zero-allocation JSON & Debezium CDC decoding:** Uses `FastNatsJsonDecoder` and `NatsMessageAdapter` (`PayloadFormat::Json` or `PayloadFormat::DebeziumCdc`) to decode incoming payloads directly into off-GC `Arrow::RecordBatch`es.
- **Projection & limit pushdown (`NatsScanExec`):** Decodes only projected columns and cleanly unsubscribes on cancellation or `LIMIT` completion.
- **Streaming `NatsSink`:** Publishes query output `RecordBatchStream`s to NATS subjects either row-by-row as JSON or in batched NDJSON payloads (`batch_mode: true`).

## Architecture / Built On

`colonnade-nats` builds on the standalone [`jgaskins/nats`](https://github.com/jgaskins/nats) client (`NATS::Client` and `NATS::JetStream`) and `colonnade-connectors` (`PayloadFormat`, `PayloadDecoder`, `NdjsonCodec`). On top of `NATS::Client`, `colonnade-nats` adds:

- `Colonnade::Connectors::FastNatsJsonDecoder` — zero-DOM streaming JSON/NDJSON decoder writing directly into `Arrow::RecordBatch`es (with fallback to `PayloadDecoder`)
- `Colonnade::Connectors::NatsMessageAdapter` — decodes `NATS::Message` / `NATS::JetStream::Message` payloads and bridges callbacks to `StreamSender`
- `Colonnade::Connectors::NatsSourceTable` & `Colonnade::Connectors::NatsScanExec` — Core NATS and JetStream streaming `TableProvider` / `ExecutionPlan`
- `Colonnade::Connectors::NatsSink` — `RecordBatchStream` publisher to NATS subjects

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-nats:
    github: colonnade-cr/nats
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `colonnade-connectors` and TLS NATS connections).

## Quick Example

```crystal
require "colonnade-nats"

nats = NATS::Client.new(URI.parse("nats://127.0.0.1:4222"))
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("event", Arrow::DataType.utf8_view, nullable: false),
])

session = Colonnade::Session.new
session.register_table("clicks", Colonnade::Connectors::NatsSourceTable.new(nats, "events.clicks", schema))

sink = Colonnade::Connectors::NatsSink.new(nats, "events.clicks.filtered")
plan = session.sql("SELECT id, event FROM clicks WHERE event = 'purchase' LIMIT 10")
sink.write_stream(session.execute_stream(plan))
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
