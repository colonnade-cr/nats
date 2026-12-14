require "socket"
require "./spec_helper"

# Minimal in-process NATS server speaking the NATS text protocol
# (`INFO`, `CONNECT`, `PING`/`PONG`, `SUB`, `UNSUB`, `PUB` -> `MSG`)
# so real `jgaskins/nats` `NATS::Client` instances connect over localhost TCP.
private class MockNatsServer
  record Sub, client : TCPSocket, mutex : Mutex, subject : String, sid : String

  getter port : Int32
  @server : TCPServer
  @subs = [] of Sub
  @subs_mutex = Mutex.new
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
        write_mutex.synchronize do
          sock << "PONG\r\n"
          sock.flush
        end
      elsif line.starts_with?("CONNECT ") || line == "PONG"
        # Accepted
      elsif line.starts_with?("SUB ")
        parts = line.split(' ')
        subject = parts[1]
        sid = parts.last
        @subs_mutex.synchronize { @subs << Sub.new(sock, write_mutex, subject, sid) }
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
        broadcast(subject, reply_to, payload)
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

  private def broadcast(subject : String, reply_to : String?, payload : Bytes) : Nil
    targets = @subs_mutex.synchronize do
      @subs.select { |s| subject_matches?(s.subject, subject) }
    end
    targets.each do |sub|
      begin
        sub.mutex.synchronize do
          sub.client << "MSG " << subject << ' ' << sub.sid << ' '
          sub.client << reply_to << ' ' if reply_to
          sub.client << payload.size << "\r\n"
          sub.client.write(payload)
          sub.client << "\r\n"
          sub.client.flush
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
end
