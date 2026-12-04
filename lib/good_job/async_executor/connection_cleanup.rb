# typed: true
# frozen_string_literal: true

require 'good_job/async_executor/reactor'

module GoodJob
  module AsyncExecutor
    # Closes the database connections of fibers whose reactor was killed, so no killed job keeps a session (and with
    # it, its advisory locks and open transaction) alive. It does so in two places:
    #
    # - While a killed reactor thread unwinds, its fibers' `ensure` blocks run, cut short wherever they yield. Rails'
    #   executor then checks their connections back in, often before GoodJob's own `ensure` could unlock the job. So a
    #   connection checked in by a reactor thread that is being killed is closed and removed instead (`CheckinGuard`).
    # - Once the thread is dead, the executor calls `release` (its `on_abandon`) with the fibers that were running,
    #   for connections that were never checked in.
    #
    # `release` finds connections by who owns them when it runs, not from any earlier list: a killed fiber's `ensure`
    # blocks may have checked out, or reconnected, a session after the fibers were snapshotted.
    #
    # Usually the reactor thread is dead by then, so nothing else touches these connections. If it ignored
    # `Thread#kill` for the whole grace period, it may still be inside one. `release` then neither waits for it nor
    # fails: it closes the connection under it, which is what unsticks it (its next read fails), and Postgres ends the
    # session either way.
    module ConnectionCleanup
      # Prepended to ActiveRecord's `ConnectionPool`.
      module CheckinGuard
        # A connection checked in from a reactor thread being killed is in an unknown state (its fiber's `ensure`
        # blocks were cut short), so it is closed rather than handed to the next caller.
        #
        #: (untyped) -> void
        def checkin(conn)
          return super if @pinned_connection.equal?(conn) || !ConnectionCleanup.killed_reactor_thread?

          ConnectionCleanup.discard(self, conn)
        rescue StandardError
          # Out of the pool either way. Raising here would cut short the rest of the dying fiber's `ensure` blocks.
          nil
        end
      end

      class << self
        # Closes every connection leased by one of the fibers and takes it out of its pool. Fibers that are dead or
        # hold nothing are skipped. Every connection is attempted; the first error is raised afterwards.
        #
        #: (Array[Fiber]) -> void
        def release(fibers)
          owners = fibers.to_set
          return if owners.empty? || !defined?(ActiveRecord::Base)

          errors = []
          each_leased_connection(owners) do |pool, adapter|
            discard(pool, adapter)
          rescue StandardError => error
            errors << error
          end
          raise errors.first if errors.any?
        end

        # Closes the adapter's connection and removes it from the pool, which also clears its lease. With
        # `active_record-async_connection_pool`'s raw pool, the raw connection is dropped, freeing its slot.
        #
        #: (untyped, untyped) -> void
        def discard(pool, adapter)
          if raw_pool?(pool)
            adapter.drop_raw_connection!
          else
            disconnect(adapter)
          end
        ensure
          pool.remove(adapter)
        end

        # Whether this is a reactor thread unwinding from `Thread#kill`.
        #
        #: () -> bool
        def killed_reactor_thread?
          thread = Thread.current
          thread.status == 'aborting' && thread.thread_variable_get(Reactor::THREAD_VARIABLE) == true
        end

      private

        #: (Set[Fiber]) { (untyped, untyped) -> void } -> void
        def each_leased_connection(owners)
          ActiveRecord::Base.connection_handler.connection_pool_list.each do |pool|
            Array(pool.connections).each do |adapter|
              yield pool, adapter if owners.include?(adapter.owner)
            end
          end
        end

        #: (untyped) -> bool
        def raw_pool?(pool)
          pool.respond_to?(:raw_pool) && !pool.raw_pool.nil?
        end

        # `disconnect!` takes the adapter's lock, which a still-running reactor thread may hold forever. If the lock is
        # taken, the raw connection is closed directly instead.
        #
        #: (untyped) -> void
        def disconnect(adapter)
          return if with_lock_if_free(adapter.lock) { adapter.disconnect! }

          raw = adapter.instance_variable_get(:@raw_connection)
          raw.close if raw.respond_to?(:close) && !(raw.respond_to?(:finished?) && raw.finished?)
        end

        # Runs the block holding the lock if it is free right now. False, without running it, if another thread or
        # fiber holds it. ActiveRecord's lock is a `Monitor` when the pool locks to a fiber, its own `ThreadMonitor`
        # when it locks to a thread, and otherwise a no-op lock.
        #
        #: (untyped) { () -> void } -> bool
        def with_lock_if_free(lock) # rubocop:disable Naming/PredicateMethod
          case lock
          when ::Monitor
            return false unless lock.try_enter

            begin
              yield
            ensure
              lock.exit
            end
          when ActiveSupport::Concurrency::ThreadMonitor
            return false unless lock.send(:mon_try_enter)

            begin
              yield
            ensure
              lock.send(:mon_exit)
            end
          else
            yield
          end
          true
        end
      end
    end
  end
end

ActiveSupport.on_load(:active_record) do
  ActiveRecord::ConnectionAdapters::ConnectionPool.prepend(GoodJob::AsyncExecutor::ConnectionCleanup::CheckinGuard)
end
