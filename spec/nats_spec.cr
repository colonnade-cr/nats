require "socket"
require "./spec_helper"

# Minimal in-process NATS server speaking the NATS text protocol
# (`INFO`, `CONNECT`, `PING`/`PONG`, `SUB`, `UNSUB`, `PUB` -> `MSG`)
# so real `jgaskins/nats` `NATS::Client` instances connect over localhost TCP.
private class MockNatsServer
  record Sub, client : TCPSocket, mutex : Mutex, subject : String, sid : String, queue_group : String?

  getter port : Int32
  getter ping_count = Atomic(Int32).new(0)
  @server : TCPServer
  @subs = [] of Sub
  @subs_mutex = Mutex.new
  @queue_rr = Hash(Tuple(String, String), Int32).new(0)
  @clients = [] of TCPSocket
  @closed = Atomic(Bool).new(false)

  def initialize
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.local_address.port
    spawn { accept_loop }
  end

  def uri : URI
    URI.parse("nats://127.0.0.1:#{@port}")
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
        @subs_mutex.synchronize { @subs.reject! { |s| s.client == sock && s.sid == sid } }
      elsif line.starts_with?("PUB ")
        parts = line.split(' ')
        subject = parts[1]
        reply_to = parts.size == 4 ? parts[2] : nil
        byte_len = parts.last.to_i
        payload = Bytes.new(byte_len)
        sock.read_fully(payload) if byte_len > 0
        sock.gets # trailing \r\n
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

describe "Querious NATS Streaming Connector (NatsMessageAdapter, NatsSourceTable, NatsSink)" do
  tick_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("seq", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("symbol", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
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
end
