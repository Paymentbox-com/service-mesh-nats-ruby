# frozen_string_literal: true

require "nats/io/client"

module ServiceMeshNats
  # Owns one NATS connection and sends messages over it. A Runtime is built
  # from a client and subscribes through its connection.
  class Client
    # The map this client was built with. The client does not otherwise use
    # it.
    attr_reader :service_map

    # Parses the connection keys of +config+ (every other key is ignored) and
    # opens the connection. A connection failure passes through unchanged.
    # Connection errors reported by nats-pure after that are logged to
    # +logger+ when one is given.
    def initialize(config, service_map, logger: nil)
      @settings = ClientSettings.parse(config)
      @service_map = service_map
      @lock = Mutex.new
      @closed = false
      @connection = NATS::IO::Client.new
      if logger
        @connection.on_error { |error| logger.warn(Log.line("connection error", error: "#{error.class}: #{error.message}")) }
      end
      @connection.connect(@settings.connect_options)
      @jetstream = @connection.jetstream
    end

    # Closes the connection and marks the client closed. Returns nil.
    # Idempotent.
    def close
      @lock.synchronize do
        return nil if @closed

        @connection.close
        @closed = true
      end
      nil
    end

    # The NATS::IO::Client this client owns. Raises Closed after close.
    def connection
      raise Closed if @closed

      @connection
    end

    # The NATS::JetStream context this client publishes with. Raises Closed
    # after close.
    def jetstream
      raise Closed if @closed

      @jetstream
    end

    # The NATS::JetStream::API::StreamInfo of the stream named by +target+'s
    # STREAM_KEY metadata, or nil when it has none, which is so for every
    # route target. It names the stream a publish to +target+ uses when no
    # per-call option overrides it. Raises Closed after close, and nats-pure's
    # error unchanged when the lookup fails.
    def stream_info(target)
      name = target.metadata.to_h[STREAM_KEY].to_s
      return nil if name.empty?

      jetstream.stream_info(name)
    end

    # The configured REQUEST_TIMEOUT_KEY in seconds. The runtime bounds the
    # wait for a double ack's confirmation with it.
    def request_timeout
      @settings.request_timeout
    end

    # Sends +message+ to a route target and returns the reply.
    #
    # Settings are read from +options+, then the target's metadata, then the
    # client's config. The request's deadline is REQUEST_TIMEOUT_KEY from
    # now, or +deadline+, a Time, when that comes first. STREAM_KEY, or a
    # REQUEST_TIMEOUT_KEY no more than DEADLINE_OFFSET_KEY, raises
    # InvalidRequest. Expiry raises NATS::Timeout, and no receiver raises
    # NATS::IO::NoRespondersError.
    #
    # A request whose time left is no more than DEADLINE_OFFSET_KEY, because
    # +deadline+ leaves too little, raises NATS::Timeout without being sent,
    # because its handler's deadline would fall before the request reached
    # it. This happens when a handler passes its own deadline down a chain of
    # requests, after work done before the call, and across retries under one
    # deadline.
    #
    # The request carries ServiceMesh::TIMEOUT_KEY, set to the time left in
    # whole milliseconds, and ServiceMesh::DEADLINE_OFFSET_KEY, set to
    # DEADLINE_OFFSET_KEY. ServiceMesh::MESSAGE_ID_KEY is copied to
    # Nats-Msg-Id.
    def request(message, options = {}, deadline: nil)
      Target.check_kind!(message.target, :route, "request")
      subject = Target.subject(message.target)
      settings = Target.merge_settings(message.target, options)
      unless settings[STREAM_KEY].to_s.empty?
        raise InvalidRequest, "#{STREAM_KEY}=#{settings[STREAM_KEY].inspect} applies to topic targets only"
      end
      timeout = Config.duration(settings, REQUEST_TIMEOUT_KEY, @settings.request_timeout)
      offset = Config.offset(settings, DEADLINE_OFFSET_KEY, @settings.deadline_offset)
      if timeout <= offset
        raise InvalidRequest, "#{REQUEST_TIMEOUT_KEY}=#{ms(timeout)} is no more than #{DEADLINE_OFFSET_KEY}=#{ms(offset)}"
      end
      nats_connection = connection

      wait = timeout
      wait = (deadline - Time.now).clamp(0, timeout) if deadline
      outgoing = message.with(metadata: message.metadata.merge(
        ServiceMesh::TIMEOUT_KEY => ms(wait).to_s,
        ServiceMesh::DEADLINE_OFFSET_KEY => ms(offset).to_s
      ))
      if outgoing.expired?
        raise NATS::Timeout, "#{ms(wait)}ms left is no more than #{DEADLINE_OFFSET_KEY}=#{ms(offset)}"
      end

      reply = nats_connection.request_msg(nats_msg(subject, outgoing), timeout: wait)
      header = reply.header || {}
      raise HandlerError.new(header[ServiceMesh::HANDLER_ERROR_KEY].to_s) if header.key?(ServiceMesh::HANDLER_ERROR_KEY)

      ServiceMesh::Message.new(target: message.target, metadata: header, payload: reply.data.to_s)
    end

    # Sends +message+ to a topic target. ServiceMesh::MESSAGE_ID_KEY is copied
    # to Nats-Msg-Id.
    #
    # Settings are read from +options+, then the target's metadata, then the
    # client's config. When they carry STREAM_KEY, the message goes out as a
    # JetStream publish that expects that stream, and publish waits for the
    # stream's ack, bounded by REQUEST_TIMEOUT_KEY. nats-pure's errors pass
    # through unchanged. They include NATS::Timeout on expiry,
    # NATS::JetStream::Error::NoStreamResponse when no stream takes the
    # subject, and NATS::JetStream::Error::APIError when the stream refuses the
    # message.
    def publish(message, options = {})
      Target.check_kind!(message.target, :topic, "publish")
      subject = Target.subject(message.target)
      settings = Target.merge_settings(message.target, options)
      stream = settings[STREAM_KEY].to_s
      msg = nats_msg(subject, message)
      if stream.empty?
        connection.publish_msg(msg)
        return nil
      end

      timeout = Config.duration(settings, REQUEST_TIMEOUT_KEY, @settings.request_timeout)
      jetstream.publish(subject, msg.data, header: msg.header, stream: stream, timeout: timeout)
      nil
    end

    private

    # +seconds+ in whole milliseconds, rounded down.
    def ms(seconds)
      (seconds * 1000).floor
    end

    # The NATS message for +message+, with its metadata as the header.
    def nats_msg(subject, message)
      NATS::Msg.new(subject: subject, data: message.payload, header: Header.outgoing_header(message.metadata))
    end
  end
end
