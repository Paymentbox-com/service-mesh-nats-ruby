# frozen_string_literal: true

module ServiceMeshNats
  class Runtime
    # Opens each JetStream subscriber's consumer and pull loop, and waits for
    # the pull loops to drain.
    module Consumers
      private

      # Looks up the subscriber's stream, then creates, updates, or looks up
      # its consumer. Returns the Consumer the server reports. nats-pure's
      # errors pass through unchanged.
      def open_consumer(settings)
        @client.jetstream.stream_info(settings.stream)
        if settings.group.nil?
          ConsumerAPI.create(@connection, settings.stream, NATS::NUID.next, settings.consumer_config, update: false)
        elsif settings.create
          ConsumerAPI.create(@connection, settings.stream, settings.group, settings.consumer_config, update: true)
        else
          ConsumerAPI.info(@connection, settings.stream, settings.group)
        end
      end

      # Opens the JetStream subscriber's consumer and a PullLoop that passes
      # each message to receive. Raises BadConfig for pull settings outside
      # their limits, before the consumer is opened.
      def consume(subscription)
        settings = subscription.jetstream
        settings.check_pull_limits!
        consumer = open_consumer(settings)
        pool = @pool
        pull_loop = nil
        pull_loop = PullLoop.new(connection: @connection, subject: subscription.subject, settings: settings,
          consumer: consumer, concurrency: @settings.concurrency, logger: @logger) do |msg, arrival|
          receive(pool, subscription, pull_loop, msg, arrival)
        end
      end

      # Returns true once every pull loop has handed over the messages it
      # received, and false when +deadline+ passes first.
      def wait_consumers_closed(pull_loops, deadline)
        until pull_loops.each_value.all?(&:drained?)
          return false if monotonic >= deadline

          sleep DRAIN_POLL
        end
        true
      end

      # Whether deliveries for +subscription+ from +consumer+ are acked.
      def acks?(subscription, consumer)
        subscription.jetstream.ack_policy != :none && consumer.acks
      end
    end
  end
end
