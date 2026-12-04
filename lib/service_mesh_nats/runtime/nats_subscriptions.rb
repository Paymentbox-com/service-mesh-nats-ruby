# frozen_string_literal: true

module ServiceMeshNats
  class Runtime
    # Opens, drains, and closes the runtime's NATS subscriptions. There is a
    # core subscription for each endpoint and core subscriber, and a pull loop
    # for each JetStream subscriber.
    module NatsSubscriptions
      # The JetStream API error codes for JetStream not enabled on the server,
      # and not enabled for the account.
      JETSTREAM_NOT_ENABLED = [10_076, 10_039].freeze

      private

      # Checks the endpoint subjects against streams, then subscribes each core
      # endpoint and subscriber and opens a pull loop for each JetStream
      # subscriber. Each is added to +nats_subscriptions+ or +pull_loops+ as it
      # opens, so abort_start can undo what opened before a failure.
      def open_receivers(nats_subscriptions, pull_loops)
        check_endpoint_streams(@client.jetstream, @subscriptions)
        @subscriptions.each do |subscription|
          if subscription.jetstream
            pull_loops[subscription] = consume(subscription)
          else
            nats_subscriptions << subscribe(subscription)
          end
        end
      end

      # Raises StreamCoversRoute when a stream covers the subject of an endpoint
      # in +subscriptions+. A server without JetStream has no streams, so the
      # check passes when nothing answers the lookup or JetStream is not
      # enabled. Other nats-pure errors pass through unchanged.
      def check_endpoint_streams(jetstream, subscriptions)
        subscriptions.each do |subscription|
          next unless subscription.replies

          begin
            name = jetstream.find_stream_name_by_subject(subscription.subject)
          rescue NATS::JetStream::Error::NotFound
            next
          rescue NATS::JetStream::Error::ServiceUnavailable => error
            # nats-pure raises it without an error code when nothing answered.
            return nil if error.err_code.nil? || JETSTREAM_NOT_ENABLED.include?(error.err_code)

            raise
          end
          raise StreamCoversRoute.new(subscription.subject, name)
        end
        nil
      end

      # A core subscription for +subscription+, plain or in its queue group.
      def subscribe(subscription)
        pool = @pool
        options = subscription.queue ? {queue: subscription.queue} : {}
        @connection.subscribe(subscription.subject, options) do |msg|
          @callbacks_running.increment
          arrival = Time.now
          dispatch(pool) { serve(subscription, msg, arrival) }
        ensure
          @callbacks_running.decrement
        end
      end

      # Returns true once every subscription has handed its waiting messages to
      # the pool, or the connection has closed, and false when +deadline+
      # passes first. nats-pure holds a subscription's waiting messages in its
      # pending_queue. The check must hold twice in a row, because nats-pure
      # takes a message off the queue just before the callback starts.
      def wait_subscriptions_drained(nats_subscriptions, deadline)
        drained = lambda do
          @connection.closed? ||
            (nats_subscriptions.all? { |nats_subscription| nats_subscription.pending_queue.empty? } &&
              @callbacks_running.value.zero?)
        end
        loop do
          if drained.call
            sleep DRAIN_POLL
            return true if drained.call
          end
          return false if monotonic >= deadline

          sleep DRAIN_POLL
        end
      end

      # Undoes a start that failed after +nats_subscriptions+ and +pull_loops+
      # opened. The pool is killed first, so a pull loop's thread waiting in
      # dispatch for a permit gives up before stop waits for it to end.
      def abort_start(nats_subscriptions, pull_loops)
        @pool.kill
        self.accepting = false
        pull_loops.each_value(&:stop)
        nats_subscriptions.each { |nats_subscription| nats_subscription.unsubscribe rescue nil } # rubocop:disable Style/RescueModifier
      end
    end
  end
end
