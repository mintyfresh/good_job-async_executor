# typed: true
# frozen_string_literal: true

require 'async'
require 'async/semaphore'
require 'concurrent'

module GoodJob
  module AsyncExecutor
    # One thread running a `Sync` reactor that takes tasks from a thread-safe queue and runs each as an Async task,
    # with at most `size` running at once.
    #
    # A task counts against the reactor's slots from `enqueue` until it finishes, so a queued task and a running task
    # are never counted twice and never missed in between.
    class Reactor
      # Pushed onto the queue by `stop`: the reactor starts nothing after it and exits once its tasks finish.
      STOP = Object.new.freeze

      #: (name: String, size: Integer, on_error: ^(Exception) -> void) -> void
      def initialize(name:, size:, on_error:)
        @size = size
        @on_error = on_error
        @queue = Thread::Queue.new
        @in_flight = Concurrent::AtomicFixnum.new(0)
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

      # Stops the reactor without waiting for its tasks.
      #
      #: () -> void
      def kill
        @thread.kill
      end

      #: () -> bool
      def alive?
        @thread.alive?
      end

      # Waits for the thread to exit, for at most `timeout` seconds (forever when nil). Nil if it is still running.
      # A thread that died with an exception counts as exited: the error was already reported.
      #
      #: (Float | Integer | nil) -> Thread?
      def join(timeout)
        @thread.join(timeout)
      rescue Exception # rubocop:disable Lint/RescueException
        @thread
      end

    private

      # A reactor that fails reports why and exits; the executor stops sending it work once its thread is dead.
      #
      #: (String) -> void
      def run(name)
        Thread.current.name = name

        Sync do |root|
          semaphore = Async::Semaphore.new(@size, parent: root)

          until (job = @queue.pop).equal?(STOP)
            start(semaphore, *job)
          end
        end
      rescue Exception => error # rubocop:disable Lint/RescueException
        report(error)
      end

      # Waits for a free slot, then starts the task in its own fiber. The slot taken at `enqueue` is released exactly
      # once: by the task when it finishes, or here if the task never started.
      #
      #: (Async::Semaphore, Proc, Array[untyped]) -> void
      def start(semaphore, task, args)
        started = false
        semaphore.async do
          started = true
          perform(task, args)
        end
      ensure
        @in_flight.decrement unless started
      end

      #: (Proc, Array[untyped]) -> void
      def perform(task, args)
        task.call(*args)
      rescue Async::Stop
        raise
      rescue Exception => error # rubocop:disable Lint/RescueException
        # An escaping error must never take the reactor down with it. concurrent-ruby's wrappers rescue only
        # StandardError, so anything else lands here. Rescuing every Exception, SystemExit and Interrupt included,
        # mirrors concurrent-ruby's own `Worker#run_task`.
        report(error)
      ensure
        @in_flight.decrement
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
