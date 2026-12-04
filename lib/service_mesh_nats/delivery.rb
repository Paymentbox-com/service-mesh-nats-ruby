# frozen_string_literal: true

module ServiceMeshNats
  # A JetStream message on its way from a pull loop to its handler. It is
  # tracked from when the runtime receives it until its handler's result or
  # Runtime#stop settles it, whichever comes first.
  class Delivery
    attr_reader :msg, :subscription, :pull_loop, :arrival

    def initialize(msg, subscription, pull_loop, arrival)
      @msg = msg
      @subscription = subscription
      @pull_loop = pull_loop
      @arrival = arrival
      @state = :waiting
      @lock = Mutex.new
    end

    # Marks the handler running, and returns false when stop already
    # settled the delivery.
    def begin
      @lock.synchronize do
        next false if @state == :settled

        @state = :running
        true
      end
    end

    # Marks the delivery settled. Returns [running, ok]: ok is false when it
    # already was settled, and running tells whether its handler had begun.
    def settle
      @lock.synchronize do
        next [false, false] if @state == :settled

        running = @state == :running
        @state = :settled
        [running, true]
      end
    end
  end
  private_constant :Delivery
end
