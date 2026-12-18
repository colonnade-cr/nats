require "nats"
require "nats/jetstream"
require "querious-connectors"

module Querious
  module Connectors
    # --------------------------------------------------------------------------
    # NATS & JetStream Streaming Connector (powered by jgaskins/nats)
    # --------------------------------------------------------------------------

    # Lightweight adapter for decoding `NATS::Message` / `NATS::JetStream::Message`
    # payloads into off-GC `RecordBatch`es and bridging subscription callbacks to
    # Querious `StreamSender`s.
    module NatsMessageAdapter
      extend self

      def decode(
        msg : NATS::Message,
        schema : Columnar::Schema,
        format : PayloadFormat = PayloadFormat::Json,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::RecordBatch
        PayloadDecoder.decode(msg.data_string, schema, format, pool)
      end

      def decode(
        msg : NATS::JetStream::Message,
        schema : Columnar::Schema,
        format : PayloadFormat = PayloadFormat::Json,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::RecordBatch
        PayloadDecoder.decode(msg.data_string, schema, format, pool)
      end

      def decode_payload(
        payload : String | Bytes,
        schema : Columnar::Schema,
        format : PayloadFormat = PayloadFormat::Json,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::RecordBatch
        str = payload.is_a?(String) ? payload : String.new(payload)
        PayloadDecoder.decode(str, schema, format, pool)
      end

      # Builds a callback bridging `NATS::Message` delivery directly into a
      # `StreamSender` with automatic batch release on early cancellation.
      def bridge_callback(
        schema : Columnar::Schema,
        sender : StreamSender,
        pool : Columnar::MemoryPool,
        format : PayloadFormat = PayloadFormat::Json,
      ) : Proc(NATS::Message, Nil)
        ->(msg : NATS::Message) do
          return if sender.cancelled?
          batch = decode(msg, schema, format, pool)
          if batch.empty?
            batch.release
          else
            sender.send(batch)
          end
        end
      end
    end

    # Unbounded streaming `TableProvider` subscribing to a NATS subject (or
    # JetStream push consumer / subject) via `jgaskins/nats` `NATS::Client`.
    class NatsSourceTable
      include TableProvider

      getter client : NATS::Client
      getter subject : String
      getter schema : Columnar::Schema
      getter format : PayloadFormat
      getter queue_group : String?
      getter? jetstream : Bool
      getter? auto_ack : Bool
      getter jetstream_consumer : NATS::JetStream::Consumer?

      def initialize(
        @client : NATS::Client,
        @subject : String,
        @schema : Columnar::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @queue_group : String? = nil,
        @jetstream : Bool = false,
        @auto_ack : Bool = true,
        @jetstream_consumer : NATS::JetStream::Consumer? = nil,
      )
      end

      def boundedness : Boundedness
        Boundedness::Unbounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        NatsScanExec.new(
          @client,
          @subject,
          @schema,
          @format,
          @queue_group,
          @jetstream,
          @auto_ack,
          @jetstream_consumer,
          projection,
          fetch,
        )
      end
    end

    # Physical scan operator for `NatsSourceTable`.
    class NatsScanExec < ExecutionPlan
      getter client : NATS::Client
      getter subject : String
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter format : PayloadFormat
      getter queue_group : String?
      getter? jetstream : Bool
      getter? auto_ack : Bool
      getter jetstream_consumer : NATS::JetStream::Consumer?
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        @client : NATS::Client,
        @subject : String,
        @full_schema : Columnar::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @queue_group : String? = nil,
        @jetstream : Bool = false,
        @auto_ack : Bool = true,
        @jetstream_consumer : NATS::JetStream::Consumer? = nil,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("NatsScanExec only has 1 partition, got #{partition}") unless partition == 0
        NatsStream.new(
          @client,
          @subject,
          @schema,
          @format,
          @queue_group,
          @jetstream,
          @auto_ack,
          @jetstream_consumer,
          @fetch,
          context,
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        kind = @jetstream || @jetstream_consumer ? "jetstream" : "core"
        parts = ["NatsScanExec: #{@subject.inspect} mode=#{kind} format=#{@format}"]
        if qg = @queue_group
          parts << "queue_group=#{qg.inspect}"
        end
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private class NatsStream < RecordBatchStream
        getter schema : Columnar::Schema

        @client : NATS::Client
        @channel : Channel(StreamMessage)
        @cancellation : CancellationToken
        @closed = Atomic(Bool).new(false)
        @in_flight = Atomic(Int32).new(0)
        @emitted = Atomic(Int64).new(0_i64)
        @sub_mutex = Mutex.new
        @subscription : NATS::Subscription? = nil

        def initialize(
          @client : NATS::Client,
          subject : String,
          @schema : Columnar::Schema,
          format : PayloadFormat,
          queue_group : String?,
          jetstream : Bool,
          auto_ack : Bool,
          jetstream_consumer : NATS::JetStream::Consumer?,
          fetch : Int64?,
          context : TaskContext,
        )
          @channel = Channel(StreamMessage).new(context.channel_capacity)
          @cancellation = context.cancellation
          sender = StreamSender.new(@channel, @cancellation)
          pool = context.memory_pool

          sub = if consumer = jetstream_consumer
                  @client.jetstream.subscribe(consumer) do |js_msg, _|
                    handle_payload(js_msg.data_string, format, fetch, sender, pool) do
                      @client.jetstream.ack(js_msg) if auto_ack
                    end
                  end
                elsif jetstream
                  @client.jetstream.subscribe(subject, queue_group: queue_group) do |js_msg, _|
                    handle_payload(js_msg.data_string, format, fetch, sender, pool) do
                      @client.jetstream.ack(js_msg) if auto_ack
                    end
                  end
                else
                  @client.subscribe(subject, queue_group: queue_group) do |msg, _|
                    handle_payload(msg.data_string, format, fetch, sender, pool) { }
                  end
                end

          @sub_mutex.synchronize do
            if @closed.get || @cancellation.cancelled?
              unsubscribe_safe(sub)
            else
              @subscription = sub
            end
          end

          # Synchronize SUB registration with the NATS server (PING/PONG RTT) so
          # publishers on other connections cannot race ahead of the subscription.
          begin
            @client.flush
          rescue
            @client.flush! rescue nil
          end
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get

          msg = @channel.receive?
          return EndOfStream.new if msg.nil?

          if msg.is_a?(StreamError)
            close
            raise msg.exception
          end

          if msg.is_a?(EndOfStream)
            close
            return msg
          end

          msg
        end

        def close : Nil
          return if @closed.swap(true)

          @cancellation.cancel
          sub = @sub_mutex.synchronize do
            s = @subscription
            @subscription = nil
            s
          end
          unsubscribe_safe(sub) if sub

          @channel.close
          drain_channel

          # Wait for any in-flight subscription callback to finish releasing its batch.
          deadline = Time.instant + 2.seconds
          while @in_flight.get > 0 && Time.instant < deadline
            sleep 1.millisecond
          end
          drain_channel
        end

        private def unsubscribe_safe(sub : NATS::Subscription) : Nil
          @client.unsubscribe(sub) rescue nil
          @client.flush! rescue nil
        end

        private def drain_channel : Nil
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Columnar::RecordBatch)
          end
        end

        private def handle_payload(
          payload : String,
          format : PayloadFormat,
          fetch : Int64?,
          sender : StreamSender,
          pool : Columnar::MemoryPool,
          &on_accepted : -> Nil
        ) : Nil
          @in_flight.add(1)
          begin
            return if @closed.get || sender.cancelled?
            if fetch && @emitted.get >= fetch
              return
            end

            batch = PayloadDecoder.decode(payload, @schema, format, pool)
            if batch.empty?
              batch.release
              on_accepted.call
              return
            end

            if fetch
              cur = @emitted.get
              remaining = (fetch - cur).to_i32
              if remaining <= 0
                batch.release
                return
              end
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            rows = batch.row_count.to_i64
            if sender.send(batch)
              on_accepted.call
              new_total = @emitted.add(rows) + rows
              if fetch && new_total >= fetch
                begin
                  @channel.send(EndOfStream.new)
                rescue Channel::ClosedError
                end
              end
            end
          rescue ex
            unless @closed.get || sender.cancelled?
              begin
                @channel.send(StreamError.new(ex))
              rescue Channel::ClosedError
              end
            end
          ensure
            @in_flight.sub(1)
          end
        end
      end
    end

    # Consumes a `RecordBatchStream` and publishes rows (individually as JSON
    # messages, or per-batch as NDJSON when `batch_mode: true`) to a NATS
    # subject via `NATS::Client#publish`, releasing every batch cleanly.
    class NatsSink
      getter client : NATS::Client
      getter subject : String
      getter? batch_mode : Bool
      getter? flush : Bool

      def initialize(
        @client : NATS::Client,
        @subject : String,
        @batch_mode : Bool = false,
        @flush : Bool = true,
      )
      end

      def write_stream(stream : RecordBatchStream) : Int64
        written = 0_i64
        stream.each_batch do |batch|
          begin
            next if batch.empty?
            if @batch_mode
              payload = String.build { |io| NdjsonCodec.write_batch(io, batch) }
              @client.publish(@subject, payload)
              written += batch.row_count
            else
              if sel = batch.selection
                sel_ptr = sel.indices_ptr
                sel.length.times do |k|
                  r = sel_ptr[k].to_i32
                  @client.publish(@subject, NdjsonCodec.row_to_json(batch, r))
                  written += 1
                end
              else
                batch.physical_row_count.times do |r|
                  @client.publish(@subject, NdjsonCodec.row_to_json(batch, r))
                  written += 1
                end
              end
            end
          ensure
            batch.release
          end
        end
        @client.flush if @flush
        written
      end

      def self.write_stream(
        stream : RecordBatchStream,
        client : NATS::Client,
        subject : String,
        batch_mode : Bool = false,
        flush : Bool = true,
      ) : Int64
        new(client, subject, batch_mode: batch_mode, flush: flush).write_stream(stream)
      end
    end
  end
end
