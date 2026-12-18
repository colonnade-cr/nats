require "socket"
require "./spec_helper"

# Minimal in-process NATS server speaking the NATS text protocol
# (`INFO`, `CONNECT`, `PING`/`PONG`, `SUB`, `UNSUB`, `PUB`/`HPUB` -> `MSG`/`HMSG`)
# so real `jgaskins/nats` `NATS::Client` instances connect over localhost TCP.
private class MockNatsServer
  record Sub, client : TCPSocket, mutex : Mutex, subject : String, sid : String, queue_group : String?
  record Published, subject : String, reply_to : String?, payload : String

  getter port : Int32
  getter ping_count = Atomic(Int32).new(0)
  getter unsub_count = Atomic(Int32).new(0)
  @server : TCPServer
  @subs = [] of Sub
  @subs_mutex = Mutex.new
  @queue_rr = Hash(Tuple(String, String), Int32).new(0)
  @clients = [] of TCPSocket
  @published = [] of Published
  @closed = Atomic(Bool).new(false)

  def initialize
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.local_address.port
    spawn { accept_loop }
  end

  def uri : URI
    URI.parse("nats://127.0.0.1:#{@port}")
  end

  def published_snapshot : Array(Published)
    @subs_mutex.synchronize { @published.dup }
  end

  def close : Nil
    return if @closed.swap(true)
    @server.close rescue nil
    @subs_mutex.synchronize do
      @clients.each { |c| c.close rescue nil }
      @clients.clear
      @subs.clear
    end
  end

  private def accept_loop : Nil
    until @closed.get
      sock = @server.accept?
      break unless sock
      register_client(sock)
    end
  rescue IO::Error
  end

  private def register_client(sock : TCPSocket) : Nil
    @subs_mutex.synchronize { @clients << sock }
    spawn handle_client(sock)
  end

  private def handle_client(sock : TCPSocket) : Nil
    write_mutex = Mutex.new
    info = %({"server_id":"mock-nats","server_name":"mock","version":"2.10.0","go":"go1.22","host":"127.0.0.1","port":#{@port},"headers":true,"max_payload":1048576,"proto":1})
    write_mutex.synchronize do
      sock << "INFO " << info << "\r\n"
      sock.flush
    end

    while (raw = sock.gets)
      line = raw.chomp('\r')
      next if line.empty?

      if line == "PING"
        @ping_count.add(1)
        write_mutex.synchronize do
          sock << "PONG\r\n"
          sock.flush
        end
      elsif line.starts_with?("CONNECT ") || line == "PONG"
        # Accepted
      elsif line.starts_with?("SUB ")
        parts = line.split(' ')
        subject = parts[1]
        queue_group = parts.size == 4 ? parts[2] : nil
        sid = parts.last
        @subs_mutex.synchronize { @subs << Sub.new(sock, write_mutex, subject, sid, queue_group) }
      elsif line.starts_with?("UNSUB ")
        parts = line.split(' ')
        sid = parts[1]
        @unsub_count.add(1)
        @subs_mutex.synchronize { @subs.reject! { |s| s.client == sock && s.sid == sid } }
      elsif line.starts_with?("PUB ")
        parts = line.split(' ')
        subject = parts[1]
        reply_to = parts.size == 4 ? parts[2] : nil
        byte_len = parts.last.to_i
        payload = Bytes.new(byte_len)
        sock.read_fully(payload) if byte_len > 0
        sock.gets # trailing \r\n
        @subs_mutex.synchronize { @published << Published.new(subject, reply_to, String.new(payload)) }
        broadcast(subject, reply_to, nil, payload)
      elsif line.starts_with?("HPUB ")
        parts = line.split(' ')
        subject = parts[1]
        if parts.size == 5
          reply_to = parts[2]
          hdr_len = parts[3].to_i
          total_len = parts[4].to_i
        else
          reply_to = nil
          hdr_len = parts[2].to_i
          total_len = parts[3].to_i
        end
        hdr_bytes = Bytes.new(hdr_len)
        sock.read_fully(hdr_bytes) if hdr_len > 0
        body_len = total_len - hdr_len
        payload = Bytes.new(body_len)
        sock.read_fully(payload) if body_len > 0
        sock.gets # trailing \r\n
        @subs_mutex.synchronize { @published << Published.new(subject, reply_to, String.new(payload)) }
        broadcast(subject, reply_to, hdr_bytes, payload)
      end
    end
  rescue IO::Error
  ensure
    @subs_mutex.synchronize do
      @subs.reject! { |s| s.client == sock }
      @clients.delete(sock)
    end
    sock.close rescue nil
  end

  private def broadcast(subject : String, reply_to : String?, headers : Bytes?, payload : Bytes) : Nil
    targets = @subs_mutex.synchronize do
      matched = @subs.select { |s| subject_matches?(s.subject, subject) }
      direct = [] of Sub
      grouped = {} of String => Array(Sub)
      matched.each do |s|
        if qg = s.queue_group
          (grouped[qg] ||= [] of Sub) << s
        else
          direct << s
        end
      end
      grouped.each do |qg, members|
        key = {subject, qg}
        idx = @queue_rr[key] % members.size
        @queue_rr[key] = idx + 1
        direct << members[idx]
      end
      direct
    end
    targets.each do |sub|
      begin
        sub.mutex.synchronize do
          if hdrs = headers
            total_len = hdrs.size + payload.size
            sub.client << "HMSG " << subject << ' ' << sub.sid << ' '
            sub.client << reply_to << ' ' if reply_to
            sub.client << hdrs.size << ' ' << total_len << "\r\n"
            sub.client.write(hdrs)
            sub.client.write(payload)
            sub.client << "\r\n"
            sub.client.flush
          else
            sub.client << "MSG " << subject << ' ' << sub.sid << ' '
            sub.client << reply_to << ' ' if reply_to
            sub.client << payload.size << "\r\n"
            sub.client.write(payload)
            sub.client << "\r\n"
            sub.client.flush
          end
        end
      rescue IO::Error
      end
    end
  end

  private def subject_matches?(pattern : String, subject : String) : Bool
    return true if pattern == subject || pattern == ">"
    p_toks = pattern.split('.')
    s_toks = subject.split('.')
    p_toks.each_with_index do |pt, i|
      return true if pt == ">"
      return false if i >= s_toks.size
      return false unless pt == "*" || pt == s_toks[i]
    end
    p_toks.size == s_toks.size
  end
end

describe "Querious NATS Streaming Connector (FastNatsJsonDecoder, NatsMessageAdapter, NatsSourceTable, NatsSink)" do
  tick_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("symbol", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
  ])

  full_types_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("i8", Querious::Columnar::DataType.int8, nullable: true),
    Querious::Columnar::Field.new("i16", Querious::Columnar::DataType.int16, nullable: true),
    Querious::Columnar::Field.new("i32", Querious::Columnar::DataType.int32, nullable: true),
    Querious::Columnar::Field.new("i64", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("u8", Querious::Columnar::DataType.uint8, nullable: true),
    Querious::Columnar::Field.new("u16", Querious::Columnar::DataType.uint16, nullable: true),
    Querious::Columnar::Field.new("u32", Querious::Columnar::DataType.uint32, nullable: true),
    Querious::Columnar::Field.new("u64", Querious::Columnar::DataType.uint64, nullable: true),
    Querious::Columnar::Field.new("f32", Querious::Columnar::DataType.float32, nullable: true),
    Querious::Columnar::Field.new("f64", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: true),
    Querious::Columnar::Field.new("short_s", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("long_s", Querious::Columnar::DataType.utf8_view, nullable: true),
  ])

  it "streams end-to-end through real jgaskins/nats NATS::Client with NatsSink and NatsSourceTable" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        # Test NatsMessageAdapter direct message decoding
        sample_msg = NATS::Message.new("ticks.test", %({"seq":42,"symbol":"SOL","price":150.5}))
        adapted = Querious::Connectors::NatsMessageAdapter.decode(sample_msg, tick_schema, pool: pool)
        begin
          adapted.row_count.should eq(1)
          adapted["seq"].as(Querious::Columnar::Int64Array)[0].should eq(42_i64)
          adapted["symbol"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("SOL")
          adapted["price"].as(Querious::Columnar::Float64Array)[0].should eq(150.5)
        ensure
          adapted.release
        end

        # Seed an in-memory source table -> NatsSink -> real NATS TCP -> NatsSourceTable -> SQL!
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        nats_source = Querious::Connectors::NatsSourceTable.new(
          sub_client,
          "ticks.live",
          tick_schema,
          queue_group: "querious-workers",
        )
        nats_source.boundedness.should eq(Querious::Boundedness::Unbounded)
        session.register_table("nats_ticks", nats_source)

        # Prepare source batch for NatsSink to publish
        src_batch = Querious::Connectors::NdjsonCodec.parse_lines([
          %({"seq":1,"symbol":"BTC","price":60000.0}),
          %({"seq":2,"symbol":"ETH","price":3000.0}),
          %({"seq":3,"symbol":"BTC","price":61000.0}),
          %({"seq":4,"symbol":"SOL","price":180.0}),
          %({"seq":5,"symbol":"BTC","price":62000.0}),
        ], tick_schema, pool)
        src_table = session.register_batches("seed_ticks", tick_schema, [src_batch])

        # Execute streaming SQL query subscribing to `ticks.live`
        query_stream = session.execute_stream(
          session.sql("SELECT seq, price FROM nats_ticks WHERE symbol = 'BTC' LIMIT 3")
        )

        # Give SUB frame a moment to be processed by mock server, then publish via NatsSink
        sub_client.flush
        published = Querious::Connectors::NatsSink.write_stream(
          session.execute_stream(session.sql("SELECT seq, symbol, price FROM seed_ticks")),
          pub_client,
          "ticks.live",
        )
        published.should eq(5_i64)
        pub_client.flush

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

        seqs.should eq([1_i64, 3_i64, 5_i64])
        prices.should eq([60000.0, 61000.0, 62000.0])

        # Also verify Debezium CDC mode over NATS feeding EMIT CHANGES + MaterializedView with clean #close!
        cdc_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
        ])
        cdc_nats = Querious::Connectors::NatsSourceTable.new(
          sub_client,
          "db.orders",
          cdc_schema,
          format: Querious::Connectors::PayloadFormat::DebeziumCdc,
        )
        session.register_table("nats_cdc_orders", cdc_nats)
        cdc_stream = session.execute_stream(
          session.sql("SELECT region, SUM(amount) AS total FROM nats_cdc_orders GROUP BY region EMIT CHANGES")
        )
        sub_client.flush

        pub_client.publish("db.orders", %({"op":"c","after":{"region":"eu","amount":100.0}}))
        pub_client.publish("db.orders", %({"op":"u","before":{"region":"eu","amount":100.0},"after":{"region":"eu","amount":175.0}}))
        pub_client.flush

        mv = Querious::MaterializedView.new(cdc_stream.schema)
        begin
          # 1st batch: +I (eu, 100.0); 2nd batch: -U (eu, 100.0), +U (eu, 175.0)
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
        mv.rows.should eq([{"region" => "eu", "total" => 175.0}])

        # Verify NatsSink batch_mode: true publishes multi-line NDJSON frames decoded cleanly by NatsSourceTable
        batch_src = Querious::Connectors::NdjsonCodec.parse_lines([
          %({"seq":10,"symbol":"AVAX","price":40.0}),
          %({"seq":11,"symbol":"AVAX","price":42.0}),
        ], tick_schema, pool)
        batch_src_tbl = session.register_batches("batch_seed", tick_schema, [batch_src])
        session.register_table("nats_batch_ticks", Querious::Connectors::NatsSourceTable.new(sub_client, "ticks.batch", tick_schema))
        batch_stream = session.execute_stream(session.sql("SELECT seq, price FROM nats_batch_ticks LIMIT 2"))
        sub_client.flush

        sink = Querious::Connectors::NatsSink.new(pub_client, "ticks.batch", batch_mode: true)
        sink.write_stream(session.execute_stream(session.sql("SELECT seq, symbol, price FROM batch_seed"))).should eq(2_i64)
        pub_client.flush

        received = batch_stream.collect_batches
        begin
          received.sum(&.row_count).should eq(2)
        ensure
          received.each(&.release)
          batch_src_tbl.release
        end
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end
    end
  end

  it "synchronizes SUB registration via PING/PONG flush, decodes HMSG headers, distributes queue groups, and propagates decode errors with zero leaks" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub1 = NATS::Client.new(mock_server.uri)
      sub2 = NATS::Client.new(mock_server.uri)

      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

        # 1. Verify NatsSourceTable performs PING/PONG RTT flush inside NatsStream#initialize
        #    so publishing immediately from pub_client without manual sub1.flush never races.
        pings_before = mock_server.ping_count.get
        session.register_table("sync_ticks", Querious::Connectors::NatsSourceTable.new(sub1, "ticks.sync", tick_schema))
        sync_stream = session.execute_stream(session.sql("SELECT seq FROM sync_ticks LIMIT 2"))
        mock_server.ping_count.get.should be > pings_before

        # Publish with NATS headers (HPUB -> HMSG) immediately without manual sub1.flush!
        hdrs = NATS::Headers.new
        hdrs["X-Origin"] = "interop-regression"
        pub_client.publish("ticks.sync", %({"seq":101,"symbol":"BTC","price":70000.0}), headers: hdrs)
        pub_client.publish("ticks.sync", %({"seq":102,"symbol":"ETH","price":4000.0}), headers: hdrs)
        pub_client.flush

        got = sync_stream.collect_batches
        seqs = [] of Int64
        begin
          got.each do |b|
            c = b["seq"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |i| seqs << c[i].not_nil! }
          end
        ensure
          got.each(&.release)
        end
        seqs.should eq([101_i64, 102_i64])

        # 2. Queue group load distribution across two concurrent subscribers without duplicates
        ch = Channel(Tuple(Int32, Int32)).new(32)
        qs1 = sub1.subscribe("ticks.qgrp", queue_group: "workers") { |m| ch.send({1, m.data_string.to_i}) }
        qs2 = sub2.subscribe("ticks.qgrp", queue_group: "workers") { |m| ch.send({2, m.data_string.to_i}) }
        sub1.flush
        sub2.flush

        10.times { |i| pub_client.publish("ticks.qgrp", i.to_s) }
        pub_client.flush

        seen = Set(Int32).new
        counts = {1 => 0, 2 => 0}
        10.times do
          w, id = ch.receive
          seen.includes?(id).should be_false
          seen.add(id)
          counts[w] += 1
        end
        seen.size.should eq(10)
        counts[1].should eq(5)
        counts[2].should eq(5)
        sub1.unsubscribe(qs1)
        sub2.unsubscribe(qs2)

        # 3. Malformed JSON error propagation with zero MemoryPool leaks
        session.register_table("bad_ticks", Querious::Connectors::NatsSourceTable.new(sub1, "ticks.bad", tick_schema))
        bad_stream = session.execute_stream(session.sql("SELECT seq FROM bad_ticks LIMIT 1"))
        pub_client.publish("ticks.bad", "not-json{{{")
        pub_client.flush
        expect_raises(JSON::ParseException) do
          bad_stream.collect_batches
        end
      ensure
        pub_client.close rescue nil
        sub1.close rescue nil
        sub2.close rescue nil
        mock_server.close
      end
    end
  end

  it "decodes single-row JSON across all primitive, boolean, inline/outline UTF-8 types, nulls, and skipped unknown fields via FastNatsJsonDecoder" do
    with_checked_pool do |pool|
      payload = %({"extra_obj":{"nested":[1,2,"hi\\"there",true,false,null]},"long_s":"this-is-an-outline-utf8-string-over-12-bytes","i8":-12,"i16":-300,"i32":-70000,"i64":-9000000000,"u8":250,"u16":60000,"u32":4000000000,"u64":18000000000000000000,"f32":1.5,"f64":-3.25e2,"flag":true,"short_s":"tiny","extra_arr":[10,{"k":null}]})
      batch = Querious::Connectors::FastNatsJsonDecoder.decode(payload, full_types_schema, pool)
      begin
        batch.row_count.should eq(1)
        batch["i8"].as(Querious::Columnar::Int8Array)[0].should eq(-12_i8)
        batch["i16"].as(Querious::Columnar::Int16Array)[0].should eq(-300_i16)
        batch["i32"].as(Querious::Columnar::Int32Array)[0].should eq(-70000_i32)
        batch["i64"].as(Querious::Columnar::Int64Array)[0].should eq(-9_000_000_000_i64)
        batch["u8"].as(Querious::Columnar::UInt8Array)[0].should eq(250_u8)
        batch["u16"].as(Querious::Columnar::UInt16Array)[0].should eq(60000_u16)
        batch["u32"].as(Querious::Columnar::UInt32Array)[0].should eq(4_000_000_000_u32)
        batch["u64"].as(Querious::Columnar::UInt64Array)[0].should eq(18_000_000_000_000_000_000_u64)
        batch["f32"].as(Querious::Columnar::Float32Array)[0].should eq(1.5_f32)
        batch["f64"].as(Querious::Columnar::Float64Array)[0].should eq(-325.0)
        batch["flag"].as(Querious::Columnar::BooleanArray)[0].should eq(true)
        batch["short_s"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("tiny")
        batch["long_s"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("this-is-an-outline-utf8-string-over-12-bytes")
      ensure
        batch.release
      end

      # Explicit nulls and missing keys in single-row fast path (and empty object `{}`)
      partial = Querious::Connectors::FastNatsJsonDecoder.decode_bytes(
        %({"i64":null,"flag":false,"short_s":null}).to_slice,
        full_types_schema,
        pool,
      )
      begin
        partial.row_count.should eq(1)
        partial["i8"].null?(0).should be_true
        partial["i64"].null?(0).should be_true
        partial["flag"].as(Querious::Columnar::BooleanArray)[0].should eq(false)
        partial["short_s"].null?(0).should be_true
        partial["long_s"].null?(0).should be_true
      ensure
        partial.release
      end

      empty_obj = Querious::Connectors::FastNatsJsonDecoder.decode("{}", full_types_schema, pool)
      begin
        empty_obj.row_count.should eq(1)
        full_types_schema.size.times { |ci| empty_obj[ci].null?(0).should be_true }
      ensure
        empty_obj.release
      end
    end
  end

  it "decodes multi-row NDJSON (>64 rows) across all types via FastNatsJsonDecoder including FastBoolBuilder growth and missing fields" do
    with_checked_pool do |pool|
      lines = (0...80).map do |i|
        if i % 5 == 0
          %({"i8":null,"flag":null,"short_s":"row-#{i}"})
        else
          %({"i8":#{(i % 100) - 50},"i16":#{i * 10},"i32":#{i * 1000},"i64":#{i.to_i64 * 100_000},"u8":#{i % 200},"u16":#{i * 20},"u32":#{i * 2000},"u64":#{i.to_u64 * 200_000},"f32":#{i + 0.25},"f64":#{i * 1.5},"flag":#{i.even?},"short_s":"s#{i}","long_s":"long-outline-value-number-#{i}","ignored":{"a":[1,2]}})
        end
      end
      ndjson = lines.join("\n") + "\n\n"
      batch = Querious::Connectors::FastNatsJsonDecoder.decode_bytes(ndjson.to_slice, full_types_schema, pool)
      begin
        batch.row_count.should eq(80)
        batch["i8"].null?(0).should be_true
        batch["flag"].null?(0).should be_true
        batch["short_s"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("row-0")
        batch["long_s"].null?(0).should be_true

        # Check row 79 (past 64-bit FastBoolBuilder word boundary)
        batch["i8"].as(Querious::Columnar::Int8Array)[79].should eq(29_i8)
        batch["i16"].as(Querious::Columnar::Int16Array)[79].should eq(790_i16)
        batch["i32"].as(Querious::Columnar::Int32Array)[79].should eq(79_000_i32)
        batch["i64"].as(Querious::Columnar::Int64Array)[79].should eq(7_900_000_i64)
        batch["u8"].as(Querious::Columnar::UInt8Array)[79].should eq(79_u8)
        batch["u16"].as(Querious::Columnar::UInt16Array)[79].should eq(1580_u16)
        batch["u32"].as(Querious::Columnar::UInt32Array)[79].should eq(158_000_u32)
        batch["u64"].as(Querious::Columnar::UInt64Array)[79].should eq(15_800_000_u64)
        batch["f32"].as(Querious::Columnar::Float32Array)[79].should eq(79.25_f32)
        batch["f64"].as(Querious::Columnar::Float64Array)[79].should eq(118.5)
        batch["flag"].as(Querious::Columnar::BooleanArray)[79].should eq(false)
        batch["flag"].as(Querious::Columnar::BooleanArray)[78].should eq(true)
        batch["long_s"].as(Querious::Columnar::Utf8ViewArray)[79].should eq("long-outline-value-number-79")
      ensure
        batch.release
      end
    end
  end

  it "falls back transparently to PayloadDecoder on escaped strings, duplicate keys, empty payloads, and unsupported schema types" do
    with_checked_pool do |pool|
      # Escaped string (quotes + newline + unicode escape)
      escaped = Querious::Connectors::FastNatsJsonDecoder.decode(
        %({"seq":7,"symbol":"A\\n\\"B\\"\\u0021","price":12.5}),
        tick_schema,
        pool,
      )
      begin
        escaped.row_count.should eq(1)
        escaped["seq"].as(Querious::Columnar::Int64Array)[0].should eq(7_i64)
        escaped["symbol"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("A\n\"B\"!")
      ensure
        escaped.release
      end

      # Duplicate key triggers fallback (last value wins in standard JSON)
      dup = Querious::Connectors::FastNatsJsonDecoder.decode(
        %({"seq":1,"seq":9,"symbol":"DUP","price":1.0}),
        tick_schema,
        pool,
      )
      begin
        dup.row_count.should eq(1)
        dup["seq"].as(Querious::Columnar::Int64Array)[0].should eq(9_i64)
      ensure
        dup.release
      end

      # Whitespace-only payload -> empty 0-row batch
      blank = Querious::Connectors::FastNatsJsonDecoder.decode("   \t\r\n  ", tick_schema, pool)
      begin
        blank.row_count.should eq(0)
        blank.empty?.should be_true
      ensure
        blank.release
      end

      # Schema with Date32 falls back cleanly
      date_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("d", Querious::Columnar::DataType.date32, nullable: false),
      ])
      db = Querious::Connectors::FastNatsJsonDecoder.decode(%({"d":20000}), date_schema, pool)
      begin
        db.row_count.should eq(1)
        db["d"].as(Querious::Columnar::Int32Array)[0].should eq(20000_i32)
      ensure
        db.release
      end
    end
  end

  it "decodes NATS::Message, NATS::JetStream::Message, String, and Bytes via NatsMessageAdapter" do
    with_checked_pool do |pool|
      # NATS::JetStream::Message decoding
      raw_js = NATS::Message.new(
        "js.ticks",
        %({"seq":55,"symbol":"DOT","price":9.75}),
        reply_to: "$JS.ACK.TICKS.C1.1.55.55.1700000000000000000.0",
      )
      js_msg = NATS::JetStream::Message.new(raw_js)
      js_batch = Querious::Connectors::NatsMessageAdapter.decode(js_msg, tick_schema, pool: pool)
      begin
        js_batch.row_count.should eq(1)
        js_batch["seq"].as(Querious::Columnar::Int64Array)[0].should eq(55_i64)
        js_batch["symbol"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("DOT")
      ensure
        js_batch.release
      end

      # decode_payload with String and Bytes in JSON and DebeziumCdc modes
      b_str = Querious::Connectors::NatsMessageAdapter.decode_payload(
        %({"seq":1,"symbol":"ADA","price":0.5}),
        tick_schema,
        pool: pool,
      )
      b_bytes = Querious::Connectors::NatsMessageAdapter.decode_payload(
        %({"seq":2,"symbol":"XRP","price":0.6}).to_slice,
        tick_schema,
        pool: pool,
      )
      cdc_bytes = Querious::Connectors::NatsMessageAdapter.decode_payload(
        %({"op":"c","after":{"seq":3,"symbol":"LINK","price":15.0}}).to_slice,
        tick_schema,
        format: Querious::Connectors::PayloadFormat::DebeziumCdc,
        pool: pool,
      )
      begin
        b_str["symbol"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("ADA")
        b_bytes["symbol"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("XRP")
        cdc_bytes.row_count.should eq(1)
        cdc_bytes["seq"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
      ensure
        b_str.release
        b_bytes.release
        cdc_bytes.release
      end
    end
  end

  it "bridges NATS::Message callbacks via NatsMessageAdapter.bridge_callback and releases cleanly on empty payloads or cancellation" do
    with_checked_pool do |pool|
      ch = Channel(Querious::StreamMessage).new(4)
      cancel = Querious::CancellationToken.new
      sender = Querious::StreamSender.new(ch, cancel)
      cb = Querious::Connectors::NatsMessageAdapter.bridge_callback(tick_schema, sender, pool)

      # Empty payload -> skipped and released without sending
      cb.call(NATS::Message.new("ticks.bridge", "   "))
      # Valid payload -> delivered on channel
      cb.call(NATS::Message.new("ticks.bridge", %({"seq":88,"symbol":"ATOM","price":8.25})))
      received = ch.receive.as(Querious::Columnar::RecordBatch)
      begin
        received.row_count.should eq(1)
        received["seq"].as(Querious::Columnar::Int64Array)[0].should eq(88_i64)
      ensure
        received.release
      end

      # Cancelled sender -> callback exits without leaking
      cancel.cancel
      cb.call(NATS::Message.new("ticks.bridge", %({"seq":89,"symbol":"ATOM","price":8.50})))
      ch.close
    end
  end

  it "subscribes in JetStream subject mode with auto_ack enabled and disabled" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

        # 1. auto_ack: true sends "+ACK" to the $JS.ACK reply_to subject
        js_ack_tbl = Querious::Connectors::NatsSourceTable.new(
          sub_client,
          "js.orders.ack",
          tick_schema,
          jetstream: true,
          auto_ack: true,
        )
        session.register_table("js_ack_orders", js_ack_tbl)
        ack_stream = session.execute_stream(session.sql("SELECT seq, symbol FROM js_ack_orders LIMIT 2"))

        ack1 = "$JS.ACK.ORDERS.C1.1.1.1.1700000001000000000.1"
        ack2 = "$JS.ACK.ORDERS.C1.1.2.2.1700000002000000000.0"
        pub_client.publish("js.orders.ack", %({"seq":1,"symbol":"BTC","price":65000.0}), reply_to: ack1)
        pub_client.publish("js.orders.ack", %({"seq":2,"symbol":"ETH","price":3500.0}), reply_to: ack2)
        pub_client.flush

        got = ack_stream.collect_batches
        begin
          got.sum(&.row_count).should eq(2)
        ensure
          got.each(&.release)
        end
        sub_client.flush

        pubs = mock_server.published_snapshot
        pubs.any? { |p| p.subject == ack1 && p.payload == "+ACK" }.should be_true
        pubs.any? { |p| p.subject == ack2 && p.payload == "+ACK" }.should be_true

        # 2. auto_ack: false does NOT send "+ACK"
        js_noack_tbl = Querious::Connectors::NatsSourceTable.new(
          sub_client,
          "js.orders.noack",
          tick_schema,
          jetstream: true,
          auto_ack: false,
        )
        session.register_table("js_noack_orders", js_noack_tbl)
        noack_stream = session.execute_stream(session.sql("SELECT seq FROM js_noack_orders LIMIT 1"))

        ack3 = "$JS.ACK.ORDERS.C2.1.3.3.1700000003000000000.0"
        pub_client.publish("js.orders.noack", %({"seq":3,"symbol":"SOL","price":190.0}), reply_to: ack3)
        pub_client.flush

        got_noack = noack_stream.collect_batches
        begin
          got_noack.sum(&.row_count).should eq(1)
        ensure
          got_noack.each(&.release)
        end
        sub_client.flush

        mock_server.published_snapshot.any? { |p| p.subject == ack3 }.should be_false
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end
    end
  end

  it "subscribes using a JetStream push Consumer object and auto-acknowledges delivered messages" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        consumer_json = %({
          "stream_name": "TICKS",
          "name": "push_worker",
          "created": "2026-01-01T00:00:00Z",
          "config": {
            "deliver_subject": "deliver.ticks.push",
            "deliver_group": "push-workers",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "replay_policy": "instant"
          },
          "delivered": {"consumer_seq": 0, "stream_seq": 0},
          "ack_floor": {"consumer_seq": 0, "stream_seq": 0},
          "num_ack_pending": 0,
          "num_redelivered": 0,
          "num_waiting": 0,
          "num_pending": 0
        })
        consumer = NATS::JetStream::Consumer.from_json(consumer_json)

        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        src = Querious::Connectors::NatsSourceTable.new(
          sub_client,
          "ignored.when.consumer.set",
          tick_schema,
          jetstream_consumer: consumer,
          auto_ack: true,
        )
        session.register_table("js_consumer_ticks", src)

        stream = session.execute_stream(session.sql("SELECT seq, price FROM js_consumer_ticks LIMIT 1"))
        ack_subj = "$JS.ACK.TICKS.push_worker.1.10.1.1700000010000000000.0"
        pub_client.publish("deliver.ticks.push", %({"seq":10,"symbol":"NEAR","price":5.5}), reply_to: ack_subj)
        pub_client.flush

        batches = stream.collect_batches
        begin
          batches.size.should eq(1)
          batches[0]["seq"].as(Querious::Columnar::Int64Array)[0].should eq(10_i64)
          batches[0]["price"].as(Querious::Columnar::Float64Array)[0].should eq(5.5)
        ensure
          batches.each(&.release)
        end
        sub_client.flush

        mock_server.published_snapshot.any? { |p| p.subject == ack_subj && p.payload == "+ACK" }.should be_true
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end
    end
  end

  it "supports wildcard NATS subjects (* and >) and slices multi-row NDJSON frames to satisfy LIMIT" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("wild_ticks", Querious::Connectors::NatsSourceTable.new(sub_client, "markets.*.ticks", tick_schema))

        stream = session.execute_stream(session.sql("SELECT seq, symbol FROM wild_ticks LIMIT 3"))
        ndjson_frame = [
          %({"seq":1,"symbol":"AAPL","price":200.0}),
          %({"seq":2,"symbol":"MSFT","price":420.0}),
        ].join("\n")
        pub_client.publish("markets.nyse.ticks", ndjson_frame)
        pub_client.publish("markets.nasdaq.ticks", [
          %({"seq":3,"symbol":"NVDA","price":130.0}),
          %({"seq":4,"symbol":"AMD","price":160.0}),
        ].join("\n"))
        pub_client.flush

        batches = stream.collect_batches
        seqs = [] of Int64
        syms = [] of String
        begin
          batches.each do |b|
            s_col = b["seq"].as(Querious::Columnar::Int64Array)
            y_col = b["symbol"].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times do |i|
              seqs << s_col[i].not_nil!
              syms << y_col[i].not_nil!
            end
          end
        ensure
          batches.each(&.release)
        end
        seqs.should eq([1_i64, 2_i64, 3_i64])
        syms.should eq(["AAPL", "MSFT", "NVDA"])
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end
    end
  end

  it "respects SelectionVector filtered batches and flush: false in NatsSink with zero leaks" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        raw_batch = Querious::Connectors::NdjsonCodec.parse_lines([
          %({"seq":1,"symbol":"BTC","price":100.0}),
          %({"seq":2,"symbol":"ETH","price":200.0}),
          %({"seq":3,"symbol":"BTC","price":300.0}),
        ], tick_schema, pool)
        sel = Querious::Columnar::SelectionVector.from_indices([0_u32, 2_u32], pool: pool)
        filtered_batch = raw_batch.with_selection(sel)
        sel.release
        raw_batch.release

        mem_tbl = session.register_batches("sel_ticks", tick_schema, [filtered_batch])
        session.register_table("sink_target", Querious::Connectors::NatsSourceTable.new(sub_client, "ticks.sel", tick_schema))

        stream = session.execute_stream(session.sql("SELECT seq FROM sink_target LIMIT 2"))
        sink = Querious::Connectors::NatsSink.new(pub_client, "ticks.sel", batch_mode: false, flush: false)
        written = sink.write_stream(session.execute_stream(session.sql("SELECT seq, symbol, price FROM sel_ticks")))
        pub_client.flush
        written.should eq(2_i64)

        got = stream.collect_batches
        seqs = [] of Int64
        begin
          got.each do |b|
            c = b["seq"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |i| seqs << c[i].not_nil! }
          end
        ensure
          got.each(&.release)
          mem_tbl.release
        end
        seqs.should eq([1_i64, 3_i64])
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end
    end
  end

  it "reports NatsScanExec metadata, boundedness, describe formatting, and rejects invalid partitions" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      client = NATS::Client.new(mock_server.uri)
      begin
        core_tbl = Querious::Connectors::NatsSourceTable.new(
          client,
          "events.core",
          tick_schema,
          queue_group: "g1",
        )
        core_tbl.boundedness.should eq(Querious::Boundedness::Unbounded)

        unbounded_plan = core_tbl.scan([0, 2], [] of Querious::LogicalExpr, nil).as(Querious::Connectors::NatsScanExec)
        unbounded_plan.boundedness.should eq(Querious::Boundedness::Unbounded)
        unbounded_plan.children.should be_empty
        unbounded_plan.schema.column_names.should eq(["seq", "price"])

        desc_core = String.build { |io| unbounded_plan.describe(io) }
        desc_core.should contain("NatsScanExec:")
        desc_core.should contain(%("events.core"))
        desc_core.should contain("mode=core")
        desc_core.should contain(%|queue_group="g1"|)
        desc_core.should contain("projection=[seq, price]")

        js_tbl = Querious::Connectors::NatsSourceTable.new(
          client,
          "events.js",
          tick_schema,
          format: Querious::Connectors::PayloadFormat::DebeziumCdc,
          jetstream: true,
        )
        bounded_plan = js_tbl.scan(nil, [] of Querious::LogicalExpr, 10_i64).as(Querious::Connectors::NatsScanExec)
        bounded_plan.boundedness.should eq(Querious::Boundedness::Bounded)
        desc_js = String.build { |io| bounded_plan.describe(io) }
        desc_js.should contain("mode=jetstream")
        desc_js.should contain("fetch=10")

        ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
        expect_raises(ArgumentError) do
          bounded_plan.execute(1, ctx)
        end
      ensure
        client.close rescue nil
        mock_server.close
      end
    end
  end

  it "sends UNSUB and drains queued RecordBatches cleanly on early stream close with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("early_ticks", Querious::Connectors::NatsSourceTable.new(sub_client, "ticks.early", tick_schema))
        stream = session.execute_stream(session.sql("SELECT seq, symbol, price FROM early_ticks"))

        unsubs_before = mock_server.unsub_count.get
        # Publish 5 messages before closing without consuming all of them
        5.times do |i|
          pub_client.publish("ticks.early", %({"seq":#{i},"symbol":"SYM#{i}","price":#{i * 1.5}}))
        end
        pub_client.flush

        # Consume only 1 batch, then immediately close the stream
        first = stream.next_message.as(Querious::Columnar::RecordBatch)
        first.release
        stream.close
        # Subsequent reads return EndOfStream cleanly
        stream.next_message.should be_a(Querious::EndOfStream)
        # Double close is idempotent
        stream.close
        sub_client.flush
        mock_server.unsub_count.get.should be > unsubs_before
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end
    end
  end

  it "skips empty NATS messages without leaking and handles server -ERR handshake failure cleanly" do
    with_checked_pool do |pool|
      mock_server = MockNatsServer.new
      pub_client = NATS::Client.new(mock_server.uri)
      sub_client = NATS::Client.new(mock_server.uri)

      begin
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("sparse_ticks", Querious::Connectors::NatsSourceTable.new(sub_client, "ticks.sparse", tick_schema))
        stream = session.execute_stream(session.sql("SELECT seq FROM sparse_ticks LIMIT 1"))

        # Publish empty/whitespace messages followed by a valid message
        pub_client.publish("ticks.sparse", "")
        pub_client.publish("ticks.sparse", "   \n  ")
        pub_client.publish("ticks.sparse", %({"seq":777,"symbol":"OK","price":1.0}))
        pub_client.flush

        got = stream.collect_batches
        begin
          got.size.should eq(1)
          got[0]["seq"].as(Querious::Columnar::Int64Array)[0].should eq(777_i64)
        ensure
          got.each(&.release)
        end
      ensure
        pub_client.close rescue nil
        sub_client.close rescue nil
        mock_server.close
      end

      # Dedicated loopback TCPServer returning NATS `-ERR` during handshake
      err_server = TCPServer.new("127.0.0.1", 0)
      err_port = err_server.local_address.port
      spawn do
        if sock = err_server.accept?
          begin
            sock << %|INFO {"server_id":"err","server_name":"err","version":"2.10.0","go":"go1.22","host":"127.0.0.1","port":#{err_port},"headers":true,"max_payload":1048576,"proto":1}\r\n|
            sock.flush
            sock.gets # CONNECT
            sock.gets # PING
            sock << "-ERR 'Authorization Violation'\r\n"
            sock.flush
          rescue IO::Error
          ensure
            sock.close rescue nil
          end
        end
      end

      begin
        expect_raises(NATS::Error, /Authorization Violation/) do
          NATS::Client.new(URI.parse("nats://127.0.0.1:#{err_port}"))
        end
      ensure
        err_server.close rescue nil
      end
    end
  end
end
