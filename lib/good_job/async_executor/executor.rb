# typed: true
# frozen_string_literal: true

require 'good_job/async_executor/queue_shape'
require 'good_job/async_executor/reactor'

module GoodJob
  module AsyncExecutor
    # Runs tasks as fibers across a fixed set of reactor threads, in place of GoodJob's thread pool executor for a
    # fiber queue group.
    #
    # Duck-types what GoodJob's `Scheduler` and concurrent-ruby's `Future`, `ScheduledTask` and `TimerSet` use: `post`
    # and its lifecycle (`running?`, `shuttingdown?`, `shutdown?`, `shutdown`, `kill`, `wait_for_termination`) plus
    # `ready_worker_count`.
    class Executor
      # concurrent-ruby's `Future` and `ScheduledTask` accept only executors that include this module.
      include Concurrent::ExecutorService

      #: QueueShape
      attr_reader :shape

      #: String
      attr_reader :name

      # `on_error` receives any error that escapes a task. By default it goes to `GoodJob.on_thread_error`, as an error
      # escaping a thread pool task does.
      #
      #: (shape: QueueShape, name: String, ?on_error: (^(Exception) -> void)?) -> void
      def initialize(shape:, name:, on_error: nil)
        raise ArgumentError, "#{self.class} needs a fiber queue shape" unless shape.fibers?

        @shape = shape
        @name = name
        @mutex = Thread::Mutex.new
        @shutting_down = false
        on_error ||= -> (error) { report_error(error) }
        @reactors = Array.new(shape.reactors) do |index|
          Reactor.new(name: "#{name}-reactor-#{index}", size: shape.fibers_per_reactor, on_error:)
        end
      end

      # Queues the task on the reactor with the most free slots. Never blocks, so tasks may post from their own fiber.
      # Returns false once shutting down, as concurrent-ruby executors do.
      #
      #: (*untyped) ?{ (*untyped) -> untyped } -> bool
      def post(*args, &task) # rubocop:disable Naming/PredicateMethod
        raise ArgumentError, 'no block given' unless task

        @mutex.synchronize do
          return false if @shutting_down

          reactor = @reactors.max_by(&:free_slots) #: as Reactor
          reactor.enqueue(task, args)
        end

        true
      end

      # How many more tasks would start right away. A reactor's queued tasks wait for that reactor's slots, so a backlog
      # on one reactor does not reduce the free slots counted on another.
      #
      #: () -> Integer
      def ready_worker_count
        @reactors.sum { |reactor| reactor.free_slots.clamp(0, nil) }
      end

      #: () -> bool
      def running?
        !@shutting_down
      end

      #: () -> bool
      def shuttingdown?
        @shutting_down && @reactors.any?(&:alive?)
      end

      #: () -> bool
      def shutdown?
        @shutting_down && @reactors.none?(&:alive?)
      end

      # Refuses new tasks and lets every accepted task, running or queued, finish.
      #
      #: () -> void
      def shutdown
        @mutex.synchronize do
          next if @shutting_down

          @shutting_down = true
          @reactors.each(&:stop)
        end
      end

      # Refuses new tasks and stops every reactor without waiting for its tasks.
      #
      #: () -> void
      def kill
        shutdown
        @reactors.each(&:kill)
      end

      # Waits for every reactor to exit, for at most `timeout` seconds in all (forever when nil). True if they all did.
      #
      #: (?(Float | Integer)?) -> bool
      def wait_for_termination(timeout = nil)
        deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + timeout if timeout

        @reactors.all? do |reactor|
          remaining = deadline && [deadline - ::Process.clock_gettime(::Process::CLOCK_MONOTONIC), 0].max
          reactor.join(remaining)
        end
      end

      # Fiber-specific additions to the scheduler's stats.
      #
      #: () -> { reactors: Integer, fibers_per_reactor: Integer }
      def stats_extras
        { reactors: shape.reactors, fibers_per_reactor: shape.fibers_per_reactor }
      end

    private

      # Reports an error that escaped a task the way GoodJob reports thread errors.
      #
      #: (Exception) -> void
      def report_error(error)
        if GoodJob.respond_to?(:_on_thread_error)
          GoodJob._on_thread_error(error)
        else
          warn("#{name}: #{error.class}: #{error.message}")
        end
      end
    end
  end
end
