# frozen_string_literal: true

module ServiceMeshNats
  # An endpoint or subscriber the runtime is running. It reads the settings
  # the runtime uses, which are the Endpoint's or Subscriber's metadata over
  # its Target's metadata.
  class Receiver
    def initialize(client, subscription, pull_loop)
      @client = client
      @subscription = subscription
      @pull_loop = pull_loop
    end

    # The receiver's target.
    def target
      @subscription.target
    end

    # The Endpoint's or Subscriber's consumer_group, or the runtime's
    # deployment group when that is empty. It is
    # ServiceMesh::CONSUMER_GROUP_NONE when the receiver has no queue group.
    def consumer_group
      @subscription.queue || ServiceMesh::CONSUMER_GROUP_NONE
    end

    # The NATS::JetStream::API::StreamInfo of the stream named by the
    # receiver's settings, or nil when they have no STREAM_KEY, which is so
    # for every endpoint. Raises Closed after the runtime's client is closed,
    # and nats-pure's error unchanged when the lookup fails.
    def stream_info
      return nil unless @subscription.jetstream

      @client.jetstream.stream_info(@subscription.jetstream.stream)
    end

    # The NATS::JetStream::API::ConsumerInfo of the consumer the receiver
    # pulls from at the time of the call, or nil when its settings have no
    # STREAM_KEY. An ordered consumer replaced after a gap is reported under
    # its new name. nats-pure reports ack_wait and inactive_threshold in
    # whole seconds, rounded down. Raises Closed after the runtime's client
    # is closed, and nats-pure's error unchanged when the lookup fails.
    def consumer_info
      return nil unless @pull_loop

      consumer = @pull_loop.consumer
      @client.jetstream.consumer_info(consumer.stream, consumer.name)
    end
  end
end
