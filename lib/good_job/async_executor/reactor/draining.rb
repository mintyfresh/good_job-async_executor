# typed: true
# frozen_string_literal: true

module GoodJob
  module AsyncExecutor
    class Reactor
      # A reactor's side of development reloading (see `ReloadGate`): the reload lock it holds while tasks run, its
      # drains, and handing it over to a replacement when a drain's task will not stop. Without a gate, only the task
      # count is kept.
      module Draining
        # When the current drain for a reload started (monotonic seconds), or nil when not draining.
        #
        #: () -> Float?
        def draining_since
          @draining_since.get
        end

        # Starts draining for a reload, as the reactor does itself before starting a task, for a reactor that cannot
        # check (its running task never yields). Returns when the current drain started.
        #
        #: () -> Float
        def begin_drain
          @draining_since.compare_and_set(nil, monotonic_now)
          @draining_since.get
        end

        # Sends `Async::Stop` to every running task, if the drain that started at `since` is still going, and keeps
        # the reactor running. A task receives the stop at its next yield.
        #
        #: (Float) -> void
        def stop_draining_tasks(since)
          @control << [:stop_draining_tasks, since]
        end

        # Readies the reactor to be killed and replaced, if the drain that started at `since` is still waiting on a
        # running task: it starts nothing more, keeps the tasks it has not started for `take_queued` instead of dropping
        # them, and stops its tasks as `stop_tasks` does. The stop matters even though the thread is about to be killed:
        # a killed fiber whose `ensure` yields (eg. for a query) can swallow the kill, leaving the thread running the
        # event loop with nothing to end it.
        #
        # False, changing nothing, once that drain's tasks have all finished, or while the reactor reloads: stopping or
        # killing it then could cut a reload short in the middle of unloading.
        #
        #: (Float) -> bool
        def hand_over_if_stuck!(since) # rubocop:disable Naming/PredicateMethod
          @replacement_lock.synchronize do
            return false if @reloading || !busy? || @draining_since.get != since

            @handing_over.make_true
          end
          stop_tasks
          true
        end

        # Whether the reactor is reloading right now.
        #
        #: () -> bool
        def reloading?
          @replacement_lock.synchronize { @reloading }
        end

        # Waits, for at most `timeout` seconds, while the reactor reloads. True once it is not reloading.
        #
        #: (Float | Integer) -> bool
        def wait_while_reloading(timeout) # rubocop:disable Naming/PredicateMethod
          deadline = monotonic_now + timeout
          sleep 0.01 while reloading? && monotonic_now < deadline
          !reloading?
        end

      private

        #: () -> void
        def initialize_draining
          # When the current drain for a reload started (monotonic seconds), or nil.
          @draining_since = Concurrent::AtomicReference.new
          @handing_over = Concurrent::AtomicBoolean.new
          # Held briefly to decide, atomically, between reloading and being handed over to a replacement.
          @replacement_lock = Thread::Mutex.new
          @reloading = false
          # Set by `stop_tasks`: no reload starts after it.
          @stopping = Concurrent::AtomicBoolean.new
        end

        # Starts nothing until every running task has finished (their `ensure` gives the reload lock back on the last
        # one), then reloads. The executor stops tasks that take too long.
        #
        #: () -> void
        def drain_and_reload
          @draining_since.compare_and_set(nil, monotonic_now)
          gate = @reload_gate
          gate.draining do
            begin
              gate.instrument_drain(name) { wait_until { @active.value.zero? } }
            rescue StandardError => error
              # A failing subscriber must neither end the reactor nor cut the drain short.
              report(error)
            end
            wait_until { @active.value.zero? }
            reload_unless_leaving(gate)
          end
        ensure
          @draining_since.set(nil)
        end

        # Reloads, unless the reactor is being handed over or stopped (decided atomically with them).
        #
        #: (untyped) -> void
        def reload_unless_leaving(gate)
          return unless @replacement_lock.synchronize { @reloading = !leaving? }

          begin
            gate.reload!
          rescue StandardError => error
            report(error)
          ensure
            @replacement_lock.synchronize { @reloading = false }
            @reload_done.signal
          end
        end

        # Whether the reactor is being handed over to a replacement or stopped for kill, so starts nothing more.
        #
        #: () -> bool
        def leaving?
          @handing_over.true? || @stopping.true?
        end

        # The gate's check for a pending reload. One that fails (eg. a file deleted while Rails' watcher scans) is
        # reported and counts as nothing pending, so the reactor carries on.
        #
        #: () -> bool
        def reload_pending?
          @reload_gate.reload_pending?
        rescue StandardError => error
          report(error)
          false
        end

        # Counts a task as running, taking the reload lock for the reactor thread if it is the first. Waits while
        # another thread unloads.
        #
        #: () -> void
        def take_reload_share
          @reload_gate.start_running if @reload_gate && @active.value.zero?
          @active.increment
        end

        # Counts a task as finished, giving the reload lock back if it was the last.
        #
        #: () -> void
        def finish_task
          @reload_gate.done_running if @active.decrement.zero? && @reload_gate
          @finished&.signal
        end

        # Gives back whatever this thread still holds of the reload lock, however the reactor ended. Nothing else can.
        #
        #: () -> void
        def release_reload_lock
          @reload_gate&.release_thread
        rescue Exception => error # rubocop:disable Lint/RescueException
          report(error)
        end

        #: () -> Float
        def monotonic_now
          ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
        end
      end
    end
  end
end
