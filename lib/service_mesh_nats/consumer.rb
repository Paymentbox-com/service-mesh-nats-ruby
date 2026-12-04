# frozen_string_literal: true

module ServiceMeshNats
  # A JetStream subscriber's consumer as the server describes it. acks is
  # false for a consumer that acks nothing. ack_wait is seconds, and backoff
  # is a list of seconds or nil. max_deliver is -1 when deliveries are
  # unlimited.
  Consumer = Data.define(:stream, :name, :acks, :ack_wait, :backoff, :max_deliver) do
    # When the server sends a delivery again unless it is acked. That is its
    # arrival plus its backoff entry when the consumer has backoff, and the
    # consumer's ack_wait otherwise. Deliveries past the end of the backoff
    # list use its last entry.
    def deadline(arrival, delivered)
      return arrival + ack_wait unless backoff&.any?

      arrival + backoff[[delivered - 1, backoff.length - 1].min]
    end

    # Whether delivery number +delivered+ is the last one the server sends.
    # A max_deliver of -1 means no limit, so no delivery is the last.
    def last_delivery?(delivered)
      max_deliver.positive? && delivered >= max_deliver
    end
  end
  private_constant :Consumer
end
