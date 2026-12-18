require "json"
require "../src/querious-nats"

module NatsBench
  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult

    pool = Querious::Columnar::MemoryPool.new
    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("symbol", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
    ])

    symbols = ["BTC", "ETH", "SOL", "AVAX"]
    # 50 NATS::Message frames each carrying a 1,000-row NDJSON batch (= 50,000 messages/events)
    batch_messages = Array(NATS::Message).new(50) do |b_idx|
      base = b_idx * 1_000
      payload = String.build(1_000 * 64) do |io|
        1_000.times do |i|
          seq = base + i
          io << %({"seq":) << seq
          io << %(,"symbol":") << symbols[seq & 3]
          io << %(","price":) << ((seq % 1000) * 1.25 + 10.0)
          io << %(,"active":) << ((seq & 1) == 0 ? "true" : "false")
          io << "}\n"
        end
      end
      NATS::Message.new("ticks.batch.#{b_idx}", payload)
    end

    # 10,000 single-row NATS::Message frames for per-message callback decode throughput
    single_messages = Array(NATS::Message).new(10_000) do |i|
      payload = %({"seq":#{i},"symbol":"#{symbols[i & 3]}","price":#{(i % 500) * 0.5 + 100.0},"active":true})
      NATS::Message.new("ticks.live", payload)
    end

    # 1. Batch NDJSON NATS::Message -> RecordBatch decode across 50k records
    results << measure("nats_json_batch_decode_50k", 50_000_i64, "msgs/s", warmup: 2, iterations: 8) do
      total_rows = 0_i64
      batch_messages.each do |msg|
        batch = Querious::Connectors::NatsMessageAdapter.decode(
          msg,
          schema,
          Querious::Connectors::PayloadFormat::Json,
          pool,
        )
        begin
          total_rows += batch.row_count
        ensure
          batch.release
        end
      end
      raise "Unexpected NATS batch row count: #{total_rows}" unless total_rows == 50_000_i64
    end

    # 2. Single-message NATS::Message -> RecordBatch decode across 10k individual messages
    results << measure("nats_single_msg_decode_10k", 10_000_i64, "msgs/s", warmup: 2, iterations: 8) do
      total_rows = 0_i64
      single_messages.each do |msg|
        batch = Querious::Connectors::NatsMessageAdapter.decode(
          msg,
          schema,
          Querious::Connectors::PayloadFormat::Json,
          pool,
        )
        begin
          total_rows += batch.row_count
        ensure
          batch.release
        end
      end
      raise "Unexpected NATS single row count: #{total_rows}" unless total_rows == 10_000_i64
    end

    report = BenchReport.new("querious-nats", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

NatsBench.run
