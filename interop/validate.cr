# Standalone live NATS + JetStream interoperability validation suite for `querious-nats`.
#
# Run from `shards/querious-nats`:
#   crystal run -Dexecution_context interop/validate.cr
#
# Optional environment overrides:
#   CONTAINER_CLI - force `docker` or `container` (auto-detected by default)
#   NATS_IMAGE    - container image (default: nats:2-alpine)

require "socket"
require "uri"
require "../src/querious-nats"

NATS_IMAGE = ENV["NATS_IMAGE"]? || "nats:2-alpine"

class ValidationRunner
  getter passed = 0
  getter failed = 0
  getter failures = [] of String

  def section(name : String, &) : Nil
    print "  [RUN ] #{name} ... "
    STDOUT.flush
    t0 = Time.instant
    begin
      yield
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @passed += 1
      puts "PASS (#{elapsed_ms}ms)"
    rescue ex
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @failed += 1
      msg = "#{name}: #{ex.class}: #{ex.message}"
      @failures << msg
      puts "FAIL (#{elapsed_ms}ms)"
      puts "         #{ex.class}: #{ex.message}"
      if bt = ex.backtrace?
        bt.first(6).each { |line| puts "           #{line}" }
      end
    end
    STDOUT.flush
  end

  def assert(cond : Bool, msg : String) : Nil
    raise "Assertion failed: #{msg}" unless cond
  end

  def assert_eq(actual, expected, msg : String = "") : Nil
    unless actual == expected
      prefix = msg.empty? ? "" : "#{msg}: "
      raise "Assertion failed: #{prefix}expected #{expected.inspect}, got #{actual.inspect}"
    end
  end
end

def run_cmd(cmd : String, args : Array(String)) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def detect_container_cli : String
  if env_cli = ENV["CONTAINER_CLI"]?
    cli = env_cli.strip
    return cli unless cli.empty?
  end
  if Process.find_executable("docker")
    code, _, _ = run_cmd("docker", ["info"])
    return "docker" if code == 0
  end
  if Process.find_executable("container")
    code, _, _ = run_cmd("container", ["ls"])
    return "container" if code == 0
  end
  raise "No container CLI found (tried `docker` and `container`; set CONTAINER_CLI to override)"
end

def find_free_port : Int32
  server = TCPServer.new("127.0.0.1", 0)
  port = server.local_address.port
  server.close
  port
end

def wait_for_nats_ready(url : String, timeout : Time::Span = 30.seconds) : Nil
  deadline = Time.instant + timeout
  last_err = "not ready"
  uri = URI.parse(url)

  while Time.instant < deadline
    begin
      client = NATS::Client.new(uri)
      begin
        client.flush!
        return if client.state == NATS::Client::State::Connected
      ensure
        client.close rescue nil
      end
    rescue ex
      last_err = "#{ex.class}: #{ex.message}"
    end
    sleep(200.milliseconds)
  end
  raise "Timed out waiting for NATS at #{url} (last error: #{last_err})"
end

def with_checked_pool(runner : ValidationRunner, & : Querious::Columnar::MemoryPool ->) : Nil
  pool = Querious::Columnar::MemoryPool.new
  begin
    yield pool
    runner.assert_eq(pool.used_bytes, 0_i64, "MemoryPool leaked bytes")
    runner.assert_eq(pool.live_allocations, 0_i64, "MemoryPool leaked allocations")
  ensure
    pool.trim_cache
  end
end

cli = detect_container_cli
port = find_free_port
nats_url = "nats://127.0.0.1:#{port}"
container_name = "querious-nats-interop-#{Process.pid}-#{Random.rand(100_000)}"
run_id = "#{Time.utc.to_unix_ms}_#{Random.rand(10_000)}"

puts "=== querious-nats Live NATS + JetStream Interop Validation ==="
puts "Container CLI : #{cli}"
puts "Image         : #{NATS_IMAGE}"
puts "URL           : #{nats_url}"
STDOUT.flush

run_cmd(cli, ["rm", "-f", container_name])
code, out_s, err_s = run_cmd(
  cli,
  [
    "run", "-d", "--rm",
    "--name", container_name,
    "-p", "127.0.0.1:#{port}:4222",
    NATS_IMAGE,
    "-js", "-p", "4222",
  ],
)
unless code == 0
  STDERR.puts "Failed to start NATS container via `#{cli}` (exit=#{code}): #{err_s} #{out_s}"
  exit 1
end

runner = ValidationRunner.new

begin
  wait_for_nats_ready(nats_url, timeout: 30.seconds)

  # 1. Core NATS handshake & ServerInfo
  runner.section("1. Core NATS handshake (INFO/CONNECT/PING/PONG) & ServerInfo") do
    client = NATS::Client.new(URI.parse(nats_url))
    begin
      client.flush!
      info = client.server_info
      runner.assert(!info.server_id.empty?, "server_id should be non-empty")
      runner.assert(!info.version.empty?, "version should be non-empty")
      runner.assert(info.headers?, "NATS server should advertise headers=true")
      runner.assert(info.proto >= 1, "NATS server should advertise proto >= 1")
      runner.assert_eq(client.state, NATS::Client::State::Connected, "client state")
    ensure
      client.close
    end
  end

  # 2. Core pub/sub with headers & binary/JSON fidelity + queue groups
  runner.section("2. Core NATS pub/sub with headers & queue groups") do
    pub = NATS::Client.new(URI.parse(nats_url))
    sub1 = NATS::Client.new(URI.parse(nats_url))
    sub2 = NATS::Client.new(URI.parse(nats_url))
    begin
      subject = "querious.interop.core.#{run_id}"
      ch = Channel(NATS::Message).new(16)
      subscription = sub1.subscribe(subject) { |msg| ch.send(msg) }
      sub1.flush

      expected_payloads = Array(Bytes).new(10) do |i|
        if i.even?
          %({"trace_id":"trace-#{i}","span_count":#{i + 1},"ok":true}).to_slice.dup
        else
          Bytes[0x00_u8, 0x01_u8, 0x0D_u8, 0x0A_u8, i.to_u8, 0xFE_u8, 0xFF_u8]
        end
      end

      10.times do |i|
        headers = NATS::Headers.new
        headers["X-Trace-Index"] = i.to_s
        headers["X-Tenant"] = "tenant-#{i % 3}"
        pub.publish(subject, expected_payloads[i], headers: headers)
      end
      pub.flush!

      received = Array(NATS::Message).new(10)
      10.times do
        select
        when msg = ch.receive
          received << msg
        when timeout(5.seconds)
          raise "Timed out waiting for message #{received.size}/10"
        end
      end

      runner.assert_eq(received.size, 10, "received count")
      10.times do |i|
        msg = received[i]
        runner.assert_eq(msg.subject, subject, "msg[#{i}].subject")
        runner.assert_eq(msg.data, expected_payloads[i], "msg[#{i}].data byte fidelity")
        hdrs = msg.headers.not_nil!
        runner.assert_eq(hdrs["X-Trace-Index"], i.to_s, "msg[#{i}].headers[X-Trace-Index]")
        runner.assert_eq(hdrs["X-Tenant"], "tenant-#{i % 3}", "msg[#{i}].headers[X-Tenant]")
      end
      sub1.unsubscribe(subscription)
      sub1.flush!

      # Queue group across 2 subscribers (no duplicates, distributed)
      qsubj = "querious.interop.queue.#{run_id}"
      qgroup = "querious-qgroup-#{run_id}"
      qch = Channel(Tuple(Int32, Int32)).new(64)
      s1 = sub1.subscribe(qsubj, queue_group: qgroup) { |msg| qch.send({1, msg.data_string.to_i}) }
      s2 = sub2.subscribe(qsubj, queue_group: qgroup) { |msg| qch.send({2, msg.data_string.to_i}) }
      sub1.flush
      sub2.flush

      40.times { |i| pub.publish(qsubj, i.to_s) }
      pub.flush!

      seen = Set(Int32).new
      counts = {1 => 0, 2 => 0}
      40.times do
        select
        when pair = qch.receive
          worker, id = pair
          raise "Duplicate queue message received: #{id}" if seen.includes?(id)
          seen.add(id)
          counts[worker] += 1
        when timeout(5.seconds)
          raise "Timed out waiting for queue messages (#{seen.size}/40)"
        end
      end
      runner.assert_eq(seen.size, 40, "unique queue messages delivered")
      runner.assert(counts[1] > 0 && counts[2] > 0, "expected both queue workers to receive messages, got #{counts.inspect}")

      sub1.unsubscribe(s1)
      sub2.unsubscribe(s2)
    ensure
      pub.close
      sub1.close
      sub2.close
    end
  end

  # 3. JetStream stream creation, durable pull consumer, nack redelivery & ack
  runner.section("3. JetStream stream, durable pull consumer, ack & redelivery") do
    client = NATS::Client.new(URI.parse(nats_url))
    begin
      js = client.jetstream
      stream_name = "QUERIOUS_PULL_#{run_id}"
      subject = "querious.js.pull.#{run_id}"

      stream = js.stream.create(
        name: stream_name,
        subjects: [subject],
        storage: :memory,
      )
      runner.assert_eq(stream.config.name, stream_name, "JetStream stream name")

      3.times do |i|
        ack = js.publish!(subject, %({"seq":#{i + 1}}))
        runner.assert_eq(ack.stream, stream_name, "pub ack stream")
        runner.assert_eq(ack.sequence, (i + 1).to_i64, "pub ack sequence")
      end

      durable_pull = "querious_pull_#{run_id}"
      pull_consumer = js.consumer.create(
        stream_name: stream_name,
        durable_name: durable_pull,
        deliver_policy: :all,
        ack_policy: :explicit,
      )

      pull_sub = js.pull_subscribe(pull_consumer)
      begin
        first_batch = pull_sub.fetch(3, timeout: 3.seconds).to_a
        runner.assert_eq(first_batch.size, 3, "pull consumer fetched 3 messages")
        runner.assert_eq(first_batch.map(&.data_string), [%({"seq":1}), %({"seq":2}), %({"seq":3})], "pull payloads")

        # Ack messages 1 & 3, NAK message 2 to verify redelivery!
        js.ack_sync(first_batch[0])
        js.nack(first_batch[1])
        js.ack_sync(first_batch[2])
        client.flush!

        redelivered = pull_sub.fetch(1, timeout: 3.seconds).to_a
        runner.assert_eq(redelivered.size, 1, "expected 1 redelivered message after nack")
        runner.assert_eq(redelivered[0].data_string, %({"seq":2}), "redelivered payload matches nacked message")
        js.ack_sync(redelivered[0])
        client.flush!
      ensure
        pull_sub.close
      end

      cinfo = js.consumer.info!(stream_name, durable_pull)
      runner.assert_eq(cinfo.num_ack_pending, 0_i64, "num_ack_pending after acking redelivered msg")
      runner.assert_eq(cinfo.ack_floor.stream_seq, 3_i64, "ack_floor.stream_seq == 3")

      js.stream.delete(stream_name)
    ensure
      client.close
    end
  end

  # 4. JetStream durable push consumer + SQL query over NatsSourceTable (replay & auto-ack)
  runner.section("4. JetStream durable push consumer -> SQL over NatsSourceTable (replay & auto-ack)") do
    with_checked_pool(runner) do |pool|
      client = NATS::Client.new(URI.parse(nats_url))
      begin
        js = client.jetstream
        stream_name = "QUERIOUS_PUSH_#{run_id}"
        subject = "querious.js.events.#{run_id}"
        deliver_subject = "querious.js.deliver.#{run_id}"
        durable_push = "querious_push_#{run_id}"

        js.stream.create(name: stream_name, subjects: [subject], storage: :memory)
        5.times do |i|
          js.publish!(subject, %({"id":#{i + 1},"kind":"js_event","val":#{(i + 1) * 10}}))
        end

        consumer = js.consumer.create(
          stream_name: stream_name,
          durable_name: durable_push,
          deliver_subject: deliver_subject,
          deliver_policy: :all,
          ack_policy: :explicit,
          idle_heartbeat: 100.milliseconds,
        )

        ev_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("kind", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
        ])

        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        js_table = Querious::Connectors::NatsSourceTable.new(
          client,
          deliver_subject,
          ev_schema,
          jetstream: true,
          auto_ack: true,
          jetstream_consumer: consumer,
        )
        session.register_table("js_events", js_table)

        js_stream = session.execute_stream(session.sql("SELECT id, val FROM js_events LIMIT 5"))
        batches = js_stream.collect_batches
        ids = [] of Int64
        vals = [] of Int64
        begin
          batches.each do |b|
            id_c = b["id"].as(Querious::Columnar::Int64Array)
            val_c = b["val"].as(Querious::Columnar::Int64Array)
            b.row_count.times do |i|
              ids << id_c[i].not_nil!
              vals << val_c[i].not_nil!
            end
          end
        ensure
          batches.each(&.release)
        end

        runner.assert_eq(ids, [1_i64, 2_i64, 3_i64, 4_i64, 5_i64], "JetStream replayed IDs")
        runner.assert_eq(vals, [10_i64, 20_i64, 30_i64, 40_i64, 50_i64], "JetStream replayed vals")

        client.flush!
        sleep(50.milliseconds)
        cinfo = js.consumer.info!(stream_name, durable_push)
        runner.assert_eq(cinfo.num_ack_pending, 0_i64, "JetStream consumer num_ack_pending after auto_ack")
        runner.assert_eq(cinfo.ack_floor.stream_seq, 5_i64, "JetStream consumer ack_floor.stream_seq")

        js.stream.delete(stream_name)
      ensure
        client.close
      end
    end
  end

  # 5. Core NatsSink + NatsSourceTable SQL filter/LIMIT, batch_mode & Debezium CDC MaterializedView
  runner.section("5. NatsSink + NatsSourceTable SQL filter/LIMIT, batch_mode & Debezium CDC") do
    with_checked_pool(runner) do |pool|
      pub = NATS::Client.new(URI.parse(nats_url))
      sub = NATS::Client.new(URI.parse(nats_url))
      begin
        tick_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("symbol", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
        ])

        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        subject = "querious.interop.ticks.#{run_id}"
        session.register_table("nats_ticks", Querious::Connectors::NatsSourceTable.new(sub, subject, tick_schema))

        src_batch = Querious::Connectors::NdjsonCodec.parse_lines([
          %({"seq":1,"symbol":"BTC","price":60000.0}),
          %({"seq":2,"symbol":"ETH","price":3000.0}),
          %({"seq":3,"symbol":"BTC","price":61500.0}),
          %({"seq":4,"symbol":"SOL","price":180.0}),
          %({"seq":5,"symbol":"BTC","price":63000.0}),
        ], tick_schema, pool)
        src_table = session.register_batches("seed_ticks", tick_schema, [src_batch])

        query_stream = session.execute_stream(
          session.sql("SELECT seq, price FROM nats_ticks WHERE symbol = 'BTC' LIMIT 3")
        )

        published = Querious::Connectors::NatsSink.write_stream(
          session.execute_stream(session.sql("SELECT seq, symbol, price FROM seed_ticks")),
          pub,
          subject,
        )
        runner.assert_eq(published, 5_i64, "NatsSink published count")

        batches = query_stream.collect_batches
        seqs = [] of Int64
        prices = [] of Float64
        begin
          batches.each do |b|
            s_col = b["seq"].as(Querious::Columnar::Int64Array)
            p_col = b["price"].as(Querious::Columnar::Float64Array)
            b.row_count.times do |i|
              seqs << s_col[i].not_nil!
              prices << p_col[i].not_nil!
            end
          end
        ensure
          batches.each(&.release)
          src_table.release
        end

        runner.assert_eq(seqs, [1_i64, 3_i64, 5_i64], "NATS SQL filtered seqs")
        runner.assert_eq(prices, [60000.0, 61500.0, 63000.0], "NATS SQL filtered prices")

        # Debezium CDC over real NATS -> MaterializedView
        cdc_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
        ])
        cdc_subj = "querious.interop.cdc.#{run_id}"
        session.register_table(
          "nats_cdc",
          Querious::Connectors::NatsSourceTable.new(sub, cdc_subj, cdc_schema, format: Querious::Connectors::PayloadFormat::DebeziumCdc),
        )
        cdc_stream = session.execute_stream(
          session.sql("SELECT region, SUM(amount) AS total FROM nats_cdc GROUP BY region EMIT CHANGES")
        )

        pub.publish(cdc_subj, %({"op":"c","after":{"region":"us","amount":120.0}}))
        pub.publish(cdc_subj, %({"op":"u","before":{"region":"us","amount":120.0},"after":{"region":"us","amount":200.0}}))
        pub.flush

        mv = Querious::MaterializedView.new(cdc_stream.schema)
        begin
          2.times do
            msg = cdc_stream.next_message
            if msg.is_a?(Querious::Columnar::RecordBatch)
              begin
                mv.apply_batch(msg)
              ensure
                msg.release
              end
            end
          end
        ensure
          cdc_stream.close
        end
        runner.assert_eq(mv.rows, [{"region" => "us", "total" => 200.0}], "NATS CDC MaterializedView")
      ensure
        pub.close
        sub.close
      end
    end
  end
ensure
  run_cmd(cli, ["rm", "-f", container_name])
end

puts "=== Summary: #{runner.passed} passed, #{runner.failed} failed ==="
unless runner.failures.empty?
  runner.failures.each { |f| puts "  FAIL: #{f}" }
end
exit(runner.failed == 0 ? 0 : 1)
