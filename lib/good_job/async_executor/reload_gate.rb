# typed: true
# frozen_string_literal: true

require 'concurrent'

module GoodJob
  module AsyncExecutor
    # Development code reloading for fiber pools.
    #
    # Rails' reload lock (`ActiveSupport::Dependencies.interlock`, a `ShareLock`) tracks its holders by thread. GoodJob
    # wraps each job in `Rails.application.reloader.wrap`, which under fibers would take the lock, and reload, from one
    # job's fiber while other jobs on the same reactor thread are mid-perform. So a fiber pool's jobs run inside
    # `Rails.application.executor.wrap` instead, and each reactor holds the lock in shared mode, on its own thread,
    # while it has any task running. Before starting a task it checks for a pending reload, and if there is one it
    # starts nothing more until its running tasks have finished, then lets the reload happen (see `Reactor`).
    #
    # Only used when `config.enable_reloading` is on; otherwise the executor never calls anything here.
    module ReloadGate
      # Instrumented around a reactor's drain: from when it stops starting tasks until its last task finished.
      DRAIN_EVENT = 'reload_drain.good_job'

      # Stands in for the reloader instance Rails keeps for a fiber in a reloader's wrap. Rails only checks that one is
      # there, or calls `complete!` on it when resetting a lost one.
      ACTIVE_RELOADER = Object.new.tap { |marker| marker.define_singleton_method(:complete!) { nil } }.freeze

      # Reactors, across every fiber pool in the process, draining or reloading right now, and the process counted. A
      # forked child has none of its parent's reactor threads, so it starts counting again from zero.
      @draining = Concurrent::AtomicFixnum.new(0)
      @draining_pid = ::Process.pid
      @fork_lock = Thread::Mutex.new

      class << self
        # Whether the app reloads code, and so fiber pools take the reload lock.
        #
        #: () -> bool
        def enabled?
          return false unless defined?(::Rails) && ::Rails.respond_to?(:application) && ::Rails.application

          ::Rails.application.config.enable_reloading == true
        end

        # Whether code has changed and is waiting to be reloaded, by Rails' own check, the one a web request makes.
        #
        # A thread waiting to unload went through the same check first, so this covers it too. Once true it stays true
        # until someone reloads. `ShareLock` exposes no supported way to see its waiters (only the debugging-only
        # `raw_state`), so this is the only signal used.
        #
        #: () -> bool
        def reload_pending?
          ::Rails.application.reloader.check! ? true : false
        end

        # Reloads, as a web request does, if it is still pending: whoever got the unload lock first may already have.
        # Waits for every other holder of the reload lock to release it.
        #
        #: () -> void
        def reload!
          ::Rails.application.reloader.wrap { nil }
        end

        # Runs a job's task within Rails' executor, but not its reloader: the reactor holds the reload lock instead, and
        # only the reactor reloads.
        #
        # Active Job wraps every `execute` in `Rails.application.reloader.wrap` too, which would check for changes and
        # unload right here, on the reactor thread. That thread already holds the only share, so unloading would not
        # wait for the other jobs on it. So the reloader is marked active for this fiber, which makes every
        # `reloader.wrap` inside it run its block directly, as it does when nested in a reloader's own wrap.
        # `active_key` is `:nodoc:` in Rails 8.1, but it is how `Reloader.active?` (and so `wrap`) decides.
        #
        #: [T] () { () -> T } -> T
        def wrap(&block)
          ::Rails.application.executor.wrap { within_reloader(&block) }
        end

        # Takes the reload lock in shared mode for the current thread, waiting while anyone unloads.
        #
        #: () -> void
        def start_running
          interlock.start_running
        end

        # Gives back one share of the reload lock the current thread took.
        #
        #: () -> void
        def done_running
          interlock.done_running
        end

        # Gives back every share of the reload lock the current thread still holds. Run as a reactor thread ends,
        # however it ends, since only the thread that took a share can give it back, and a share left on a dead
        # thread would keep every reload waiting forever. Shares can be left over when a killed reactor's fibers had
        # their `ensure` blocks (and with them `executor.wrap`'s) cut short.
        #
        # `ShareLock` keeps no public count per thread, so it is read from its `raw_state`.
        #
        #: () -> void
        def release_thread
          held = interlock.raw_state { |threads| threads.dig(Thread.current, :sharing) }.to_i
          held.times { interlock.done_running }
        end

        # Counts a reactor as draining (see `draining?`) for the length of the block.
        #
        #: [T] () { () -> T } -> T
        def draining
          counter = draining_counter
          counter.increment
          begin
            yield
          ensure
            counter.decrement
          end
        end

        # Whether any reactor in the process is draining for a reload, or reloading. A reactor reloading waits for
        # every other holder of the reload lock, so a busy reactor drains too, even with no task waiting.
        #
        #: () -> bool
        def draining?
          draining_counter.value.positive?
        end

        # The count of draining reactors in this process.
        #
        #: () -> Concurrent::AtomicFixnum
        def draining_counter
          return @draining if @draining_pid == ::Process.pid

          @fork_lock.synchronize do
            unless @draining_pid == ::Process.pid
              @draining = Concurrent::AtomicFixnum.new(0)
              @draining_pid = ::Process.pid
            end
            @draining
          end
        end

        # Instruments a reactor's drain.
        #
        #: [T] (String) { () -> T } -> T
        def instrument_drain(reactor_name, &block)
          ActiveSupport::Notifications.instrument(DRAIN_EVENT, reactor: reactor_name, &block)
        end

        # Runs the block with the app's reloader counted as active for the current fiber, unless it already is.
        #
        #: [T] () { () -> T } -> T
        def within_reloader
          state = ActiveSupport::IsolatedExecutionState
          key = ::Rails.application.reloader.active_key
          return yield if state.key?(key)

          state[key] = ACTIVE_RELOADER
          begin
            yield
          ensure
            state.delete(key)
          end
        end

        #: () -> untyped
        def interlock
          ActiveSupport::Dependencies.interlock
        end
      end
    end
  end
end
