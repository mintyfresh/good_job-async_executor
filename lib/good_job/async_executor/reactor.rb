# typed: true
# frozen_string_literal: true

require 'async'
require 'async/condition'
require 'concurrent'

module GoodJob
  module AsyncExecutor
    # One thread running a `Sync` reactor that takes tasks from a thread-safe queue and runs each as an Async task,
    # with at most `size` running at once.
    #
    # A task counts against the reactor's slots from `enqueue` until it finishes, so a queued task and a running task
    # are never counted twice and never missed in between.
    #
    # It ends in up to three steps, as the executor needs: `stop` drains it, `stop_tasks` interrupts its tasks at their
    # next yield, and `abandon` kills its thread for tasks that never yield.
    #
    # With a `reload_gate` (development code reloading, see `ReloadGate`), the reactor thread holds the reload lock in
    # shared mode while it has a task running. Before starting each task it checks for a pending reload; if there is
    # one, it starts nothing more until its running tasks have finished, gives the lock back, and reloads. Without a
    # gate it never touches the reload lock.
    class Reactor
      # Pushed onto the queue by `stop`: the reactor starts nothing after it and exits once its tasks finish.
      STOP = Object.new.freeze

      # Set on every reactor thread, so code running there (eg. `ConnectionCleanup`) can tell it apart.
      THREAD_VARIABLE = :good_job_async_executor_reactor

      #: String
      attr_reader :name

      #: (name: String, size: Integer, on_error: ^(Exception) -> void, ?reload_gate: untyped) -> void
      def initialize(name:, size:, on_error:, reload_gate: nil)
        @name = name
        @size = size
        @on_error = on_error
        @reload_gate = reload_gate
        @queue = Thread::Queue.new
        @in_flight = Concurrent::AtomicFixnum.new(0)
        # Tasks started and not yet finished. Only the reactor thread changes it.
        @active = Concurrent::AtomicFixnum.new(0)
        @control = Thread::Queue.new
        @running = [] #: Array[Fiber]
        @running_lock = Thread::Mutex.new
        @tasks = Set.new #: Set[Async::Task]
        # The task taken off the queue and not started yet.
        @pending = nil #: [Proc, Array[untyped]]?
        # When the current drain for a reload started (monotonic seconds), or nil.
        @draining_since = Concurrent::AtomicReference.new
        @handing_over = Concurrent::AtomicBoolean.new
        @abandoning = Concurrent::AtomicBoolean.new
        # Set once the reactor counts as exited: when `run` ends, or, for an abandoned reactor, once its hook is done.
        @exited = Concurrent::Event.new
        @thread = Thread.new { run(name) }
      end

      # Slots not taken by a running or queued task. Negative when more tasks are queued than the reactor can start.
      #
      #: () -> Integer
      def free_slots
        @size - @in_flight.value
      end

      # Whether the reactor already has as many tasks waiting as it can run, on top of a full set running. Like
      # GoodJob's thread pool (`max_queue` = `max_threads`, discard on overflow), a full reactor takes no more tasks.
      #
      #: () -> bool
      def full?
        @in_flight.value >= @size * 2
      end

      # Whether a task is running.
      #
      #: () -> bool
      def busy?
        @active.value.positive?
      end

      # Whether a task is waiting to start.
      #
      #: () -> bool
      def queued?
        @in_flight.value > @active.value
      end

      # Queues a task to run on this reactor. Never blocks, so it is safe to call from a fiber on any reactor.
      #
      #: (Proc, Array[untyped]) -> void
      def enqueue(task, args)
        @in_flight.increment
        @queue << [task, args]
      end

      # Starts nothing queued after this call, and lets the thread exit once every earlier task has finished.
      #
      #: () -> void
      def stop
        @queue << STOP
      end

      # Sends `Async::Stop` to every running task and starts nothing more, dropping queued tasks. A task receives the
      # stop at its next yield, so one that never yields keeps the reactor alive until `abandon`.
      #
      #: () -> void
      def stop_tasks
        @control << [:stop_tasks]
      end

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

      # Readies the reactor to be killed and replaced: it starts nothing more, keeps the tasks it has not started for
      # `take_queued` instead of dropping them, and stops its tasks as `stop_tasks` does.
      #
      # The stop matters even though the thread is about to be killed: a killed fiber whose `ensure` yields (eg. for a
      # query) can swallow the kill, leaving the thread running the event loop with nothing to end it.
      #
      #: () -> void
      def hand_over!
        @handing_over.make_true
        stop_tasks
      end

      # The tasks a reactor handed over had not started, oldest first. Only for a reactor that is no longer running.
      #
      #: () -> Array[[Proc, Array[untyped]]]
      def take_queued
        jobs = [@pending].compact
        until (job = @queue.pop(timeout: 0)).nil?
          jobs << job unless job.equal?(STOP)
        end
        @pending = nil
        jobs
      end

      # The fibers currently running a task.
      #
      #: () -> Array[Fiber]
      def running_fibers
        @running_lock.synchronize { @running.dup }
      end

      # Kills the thread, waits up to `grace` seconds for it to die, then yields the fibers that were running a task.
      #
      # The fibers are snapshotted first, since each removes itself as it unwinds. Killing the thread still runs their
      # `ensure` blocks, with a working scheduler, so they may do IO and even resume other fibers; yielding only after
      # the thread is dead means nothing uses what they hold while the block releases it. A thread stuck in a call
      # that ignores `Thread#kill` is given up on after `grace`, so this never hangs. Only the first call does
      # anything; the reactor counts as exited once the block returns.
      #
      #: (Float | Integer) { (Array[Fiber]) -> void } -> void
      def abandon(grace)
        return unless @abandoning.make_true

        begin
          fibers = running_fibers
          @thread.kill
          @thread.join(grace)
          yield fibers
        ensure
          @exited.set
        end
      end

      #: () -> bool
      def alive?
        !@exited.set?
      end

      # Waits for the reactor to exit, for at most `timeout` seconds (forever when nil). Nil if it is still running. An
      # abandoned reactor exits once its fibers are handed over, even if its thread never dies.
      #
      #: (Float | Integer | nil) -> Thread?
      def join(timeout)
        @thread if @exited.wait(timeout)
      end

    private

      # A reactor that fails reports why and exits; the executor stops sending it work once its thread is dead.
      #
      #: (String) -> void
      def run(name)
        Thread.current.name = name
        Thread.current.thread_variable_set(THREAD_VARIABLE, true)

        Sync do |root|
          # Signalled whenever a task finishes.
          @finished = Async::Condition.new
          # Transient, so it never keeps a drained reactor from exiting.
          root.async(transient: true) { control(root) }

          until @handing_over.true? || (job = @queue.pop).equal?(STOP)
            start(root, *job)
          end
        end
      rescue Exception => error # rubocop:disable Lint/RescueException
        report(error)
      ensure
        # Tasks still queued when `stop_tasks` ends the loop never run. The executor refuses new tasks before it stops
        # a reactor, so nothing is enqueued after this. A reactor being replaced keeps them for its successor.
        unless @handing_over.true?
          until @queue.empty?
            job = @queue.pop
            @in_flight.decrement unless job.equal?(STOP)
          end
        end
        release_reload_lock
        # An abandoned reactor exits only once its fibers have been handed over.
        @exited.set unless @abandoning.true?
      end

      # Runs commands from other threads. Stopping the root stops every task and the loop, wherever each is waiting.
      #
      #: (Async::Task) -> void
      def control(root)
        loop do
          command, since = @control.pop
          case command
          when :stop_tasks
            return root.stop
          when :stop_draining_tasks
            @tasks.to_a.each(&:stop) if since == @draining_since.get
          end
        end
      end

      # Waits for a free slot (and, when a reload is pending, for every running task to finish and the reload), then
      # starts the task in its own fiber. The slot taken at `enqueue` is released exactly once: by the task when it
      # finishes, or here if the task never started.
      #
      #: (Async::Task, Proc, Array[untyped]) -> void
      def start(root, task, args)
        @pending = [task, args]
        started = false
        wait_until { @active.value < @size }
        drain_and_reload if @reload_gate && (@draining_since.get || @reload_gate.reload_pending?)
        # A reactor being replaced leaves the task to its successor.
        return if @handing_over.true?

        take_reload_share
        begin
          root.async do
            started = true
            @pending = nil
            perform(task, args)
          end
        ensure
          finish_task unless started
        end
      ensure
        @pending = nil unless @handing_over.true?
        @in_flight.decrement unless started
      end

      # Starts nothing until every running task has finished (their `ensure` gives the reload lock back on the last
      # one), then reloads. The executor stops tasks that take too long.
      #
      #: () -> void
      def drain_and_reload
        @draining_since.compare_and_set(nil, monotonic_now)
        gate = @reload_gate
        gate.draining do
          gate.instrument_drain(name) { wait_until { @active.value.zero? } }
          next if @handing_over.true?

          begin
            gate.reload!
          rescue StandardError => error
            report(error)
          end
        end
      ensure
        @draining_since.set(nil)
      end

      #: () { () -> bool } -> void
      def wait_until
        @finished.wait until yield
      end

      #: (Proc, Array[untyped]) -> void
      def perform(task, args)
        @running_lock.synchronize { @running << Fiber.current }
        @tasks << Async::Task.current
        task.call(*args)
      rescue Async::Stop
        raise
      rescue Exception => error # rubocop:disable Lint/RescueException
        # An escaping error must never take the reactor down with it. concurrent-ruby's wrappers rescue only
        # StandardError, so anything else lands here. Rescuing every Exception, SystemExit and Interrupt included,
        # mirrors concurrent-ruby's own `Worker#run_task`.
        report(error)
      ensure
        @tasks.delete(Async::Task.current)
        @running_lock.synchronize { @running.delete(Fiber.current) }
        @in_flight.decrement
        finish_task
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

      #: (Exception) -> void
      def report(task_error)
        @on_error.call(task_error)
      rescue Exception => error # rubocop:disable Lint/RescueException
        # A handler that raises, even a non-StandardError, must not take the reactor down either.
        warn("#{self.class}: error handler raised #{error.class}: #{error.message}")
      end
    end
  end
end
