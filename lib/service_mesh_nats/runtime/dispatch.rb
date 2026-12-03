# frozen_string_literal: true

require "concurrent"

module ServiceMeshNats
  class Runtime
    # Runs handlers on the pool, bounded by the runtime's permits, and holds
    # whether the runtime accepts new messages.
    module Dispatch
      PERMIT_POLL = 0.1

      private

      def accepting?
        @accept_lock.synchronize { @accepting }
      end

      def accepting=(on)
        @accept_lock.synchronize { @accepting = on }
      end

      # Runs the block on +pool+, bounded by the runtime's permits. +pool+ is
      # the pool of the start that opened the receiver. Returns false, and does
      # not run the block, for a message arriving after the runtime stopped
      # accepting or after that pool shut down, so a receiver left over from a
      # failed start runs no handlers once a later start accepts again.
      #
      # Every message, core or JetStream, waits here for a permit. The permit
      # is returned when the block finishes, or right away when it does not
      # run.
      def dispatch(pool, &block)
        until @permits.try_acquire(1, PERMIT_POLL)
          return false unless accepting? && pool.running?
        end

        @accept_lock.synchronize do
          unless @accepting && pool.running?
            @permits.release
            return false
          end

          pool.post do
            block.call
          ensure
            @permits.release
          end
        end
        true
      rescue Concurrent::RejectedExecutionError
        @permits.release
        false
      end
    end
  end
end
