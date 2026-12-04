# typed: true
# frozen_string_literal: true

require 'good_job/async_executor/errors'
require 'good_job/async_executor/hard_stop'
require 'good_job/async_executor/queue_shape'
require 'good_job/async_executor/reactor'

module GoodJob
  module AsyncExecutor
    # Runs tasks as fibers across a fixed set of reactor threads, in place of GoodJob's thread pool executor for a
    # fiber queue group.
    #
    # Duck-types what GoodJob's `Scheduler` and concurrent-ruby's `Future`, `ScheduledTask` and `TimerSet` use: `post`
    # and its lifecycle (`running?`, `shuttingdown?`, `shutdown?`, `shutdown`, `kill`, `wait_for_termination`) plus
    # `ready_worker_count`. In a forked child each of these first sets the executor up for the child's process (see
    # `reset_if_forked`).
    class Executor
      # concurrent-ruby's `Future` and `ScheduledTask` accept only executors that include this module.
      include Concurrent::ExecutorService

      # How long a killed reactor thread gets to die, running its fibers' `ensure` blocks, before `on_abandon` runs
      # anyway.
      ABANDON_GRACE = 0.5

      # How often, with a reload gate, the executor checks on reactors draining for a reload.
      WATCH_INTERVAL = 0.1

      # How often, at most, the executor itself asks whether a reload is pending for a busy reactor with tasks waiting.
      # Without an evented file watcher each check scans the app's files, and reactors already check before each task.
      PENDING_CHECK_INTERVAL = 0.5

      #: QueueShape
      attr_reader :shape

      #: String
      attr_reader :name

      # `on_error` receives any error that escapes a task or `on_abandon`. By default it goes to
      # `GoodJob.on_thread_error`, as an error escaping a thread pool task does.
      #
      # `shutdown_timeout` returns GoodJob's `shutdown_timeout` for the pool, read when needed. Tasks `kill` stops get
      # `AsyncExecutor.hard_stop_timeout` to unwind before their reactors are killed, or `shutdown_timeout` when that
      # is shorter and not negative. `on_abandon` receives the fibers still running on each reactor about to be killed,
      # so whatever they hold can be released.
      #
      # `reload_gate` (`ReloadGate`, in development) makes reactors hold the reload lock and drain for reloads. A drain
      # gets `shutdown_timeout` (`hard_stop_timeout` when that is nil or negative), then its tasks are stopped as `kill`
      # does: `Async::Stop`, and if a task still has not stopped after as long again, the reactor is killed, its fibers
      # go to `on_abandon`, and a fresh reactor takes its place and its queued tasks. `on_replace` receives the fibers
      # of a reactor about to be replaced, before it is killed, and returns a callable run once it has been abandoned
      # (eg. to release what its jobs claimed, read while they still run).
      #
      # @rbs shape: QueueShape
      # @rbs name: String
      # @rbs on_error: (^(Exception) -> void)?
      # @rbs shutdown_timeout: ^() -> (Float | Integer)?
      # @rbs on_abandon: ^(Array[Fiber]) -> void
      # @rbs on_replace: ^(Array[Fiber]) -> (^() -> void)?
      # @rbs reload_gate: untyped
      # @rbs return: void
      def initialize(shape:, name:, on_error: nil, shutdown_timeout: -> {}, # rubocop:disable Metrics/ParameterLists
                     on_abandon: -> (_fibers) {}, on_replace: -> (_fibers) {}, reload_gate: nil)
        raise ArgumentError, "#{self.class} needs a fiber queue shape" unless shape.fibers?

        @shape = shape
        @name = name
        @shutdown_timeout = shutdown_timeout
        @on_abandon = on_abandon
        @on_replace = on_replace
        @mutex = Thread::Mutex.new
        @shutting_down = false
        @on_error = on_error || -> (error) { report_error(error) }
        @reload_gate = reload_gate
        start_reactors
      end

      # Queues the task on the live reactor with the most free slots. Never blocks, so tasks may post from their own
      # fiber. Returns false, discarding the task, once shutting down or when every live reactor is full, as GoodJob's
      # thread pool does with `fallback_policy: :discard`.
      #
      #: (*untyped) ?{ (*untyped) -> untyped } -> bool
      def post(*args, &task) # rubocop:disable Naming/PredicateMethod
        raise ArgumentError, 'no block given' unless task

        @mutex.synchronize do
          reset_if_forked!(rebuild: true)
          return false if @shutting_down

          reactor = @reactors.select(&:alive?).max_by(&:free_slots)
          return false if reactor.nil? || reactor.full?

          reactor.enqueue(task, args)
        end

        true
      end

      # Tasks can be discarded when every reactor is full.
      #
      #: () -> bool
      def can_overflow?
        true
      end

      # How many more tasks would start right away. A reactor's queued tasks wait for that reactor's slots, so a backlog
      # on one reactor does not reduce the free slots counted on another.
      #
      #: () -> Integer
      def ready_worker_count
        reset_if_forked
        @reactors.select(&:alive?).sum { |reactor| reactor.free_slots.clamp(0, nil) }
      end

      # False once shutting down, or once every reactor has died.
      #
      #: () -> bool
      def running?
        reset_if_forked
        !@shutting_down && @reactors.any?(&:alive?)
      end

      #: () -> bool
      def shuttingdown?
        reset_if_forked
        @shutting_down && @reactors.any?(&:alive?)
      end

      # True once every reactor has exited, whether shut down or dead, so GoodJob can restart the pool.
      #
      #: () -> bool
      def shutdown?
        reset_if_forked
        @reactors.none?(&:alive?)
      end

      # Refuses new tasks and lets every accepted task, running or queued, finish.
      #
      #: () -> void
      def shutdown
        @mutex.synchronize do
          # A child shutting down before using the executor has nothing to stop, so builds nothing.
          reset_if_forked!(rebuild: false)
          next if @shutting_down

          @shutting_down = true
          @reactors.each(&:stop)
          @watch_stop.set
        end
      end

      # Refuses new tasks, drops queued ones and stops running ones, as killing a thread pool does, but never hangs on a
      # task that does not yield.
      #
      # Each running task gets `Async::Stop` at its next yield, and has `kill_grace` to unwind. A reactor still running
      # after that has a task that never yields, so its thread is killed, which runs its fibers' `ensure` blocks out
      # of order and possibly cut short. Once the thread is dead (or after `ABANDON_GRACE`), `on_abandon`
      # gets the fibers that were running, from this thread, to release whatever they still hold.
      #
      #: () -> void
      def kill
        shutdown
        @reactors.each(&:stop_tasks)
        grace = kill_grace
        abandon_stuck(grace) unless wait_for_termination(grace)
      end

      # The fibers currently running a task, across every reactor.
      #
      #: () -> Array[Fiber]
      def running_fibers
        reset_if_forked
        @reactors.flat_map(&:running_fibers)
      end

      # Waits for every reactor to exit, for at most `timeout` seconds in all (forever when nil). True if they all did.
      #
      #: (?(Float | Integer)?) -> bool
      def wait_for_termination(timeout = nil)
        reset_if_forked
        deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + timeout if timeout

        remaining = -> { deadline && [deadline - ::Process.clock_gettime(::Process::CLOCK_MONOTONIC), 0].max }
        @reactors.all? do |reactor|
          reactor.join(remaining.call)
        end && (@watchdog.nil? || !@watchdog.join(remaining.call).nil?)
      end

      # Fiber-specific additions to the scheduler's stats.
      #
      #: () -> { reactors: Integer, fibers_per_reactor: Integer }
      def stats_extras
        { reactors: shape.reactors, fibers_per_reactor: shape.fibers_per_reactor }
      end

    private

      # Builds every reactor, and the watchdog with a reload gate, for this process.
      #
      #: () -> void
      def start_reactors
        @reactors = Array.new(shape.reactors) { |index| build_reactor(index) }
        @watch_stop = Concurrent::Event.new
        @watchdog = (Thread.new { watch } if @reload_gate)
        @pid = ::Process.pid
      end

      # A forked child has none of its parent's reactor or watchdog threads (see `Reactor#forked?`). As
      # concurrent-ruby's thread pool resets itself after a fork, the first use of the executor in a child sets it up
      # for this process: running at the fork, it starts fresh reactors; shut down or shutting down, it counts as
      # terminated. The parent's queued tasks, and everything its reactor threads held, are left behind.
      #
      #: () -> void
      def reset_if_forked
        return if @pid == ::Process.pid

        @mutex.synchronize { reset_if_forked!(rebuild: true) }
      end

      # `reset_if_forked`, holding the mutex. Without `rebuild`, a running executor is left with no reactors, for
      # `shutdown` to mark shut down.
      #
      #: (rebuild: bool) -> void
      def reset_if_forked!(rebuild:)
        return if @pid == ::Process.pid
        return start_reactors if rebuild && !@shutting_down

        @reactors = []
        @watch_stop = Concurrent::Event.new
        @watchdog = nil
        @pid = ::Process.pid
      end

      # Abandons every reactor still running. One reloading goes last, after up to another `grace` for its reload: one
      # killed mid-reload could leave the app half unloaded, and the reload may be waiting on the others.
      #
      #: (Float | Integer) -> void
      def abandon_stuck(grace)
        reloading, stuck = @reactors.select(&:alive?).partition(&:reloading?)
        stuck.each { |reactor| abandon(reactor) }
        reloading.each do |reactor|
          abandon(reactor) unless reactor.wait_while_reloading(grace) && reactor.join(ABANDON_GRACE)
        end
      end

      # How long stopped tasks get before their reactors are killed: `hard_stop_timeout`, bounded by a non-negative
      # `shutdown_timeout`.
      #
      #: () -> (Float | Integer)
      def kill_grace
        hard_stop = AsyncExecutor.hard_stop_timeout
        timeout = @shutdown_timeout.call
        timeout.nil? || timeout.negative? ? hard_stop : [timeout, hard_stop].min
      end

      # How long a drain for a reload gets before its tasks are stopped, and then before its reactor is replaced:
      # `shutdown_timeout`, or `hard_stop_timeout` when that is nil or negative.
      #
      #: () -> (Float | Integer)
      def drain_grace
        timeout = @shutdown_timeout.call
        timeout.nil? || timeout.negative? ? AsyncExecutor.hard_stop_timeout : timeout
      end

      #: (Integer) -> Reactor
      def build_reactor(index)
        Reactor.new(name: "#{name}-reactor-#{index}", size: shape.fibers_per_reactor, on_error: @on_error,
                    reload_gate: @reload_gate, on_crash: -> (reactor) { replace_crashed(reactor) })
      end

      # With a reload gate, until shutdown: starts a drain on a reactor that cannot check for a reload itself, and
      # stops the tasks of a drain that takes too long.
      #
      #: () -> void
      def watch
        Thread.current.name = "#{name}-reload-watch"
        # Per reactor slot: the drain whose tasks were stopped, and when a pending reload was last checked for.
        @stopped_drains = {} #: Hash[Integer, Float]
        @pending_checked_at = Hash.new(-Float::INFINITY) #: Hash[Integer, Float]
        until @watch_stop.wait(WATCH_INTERVAL)
          @reactors.each_with_index do |reactor, index|
            watch_drain(reactor, index)
          rescue StandardError => error
            @on_error.call(error)
          end
        end
      end

      # A reactor checks for a reload before starting each task, but not while it waits for a free slot, nor while a
      # task that never yields holds its thread; so a busy reactor with a task waiting is checked here too, as is any
      # busy reactor while another one drains (that one's reload waits for it). A drain gets `drain_grace` to finish,
      # then its tasks are stopped, and once as long again has passed the reactor is replaced.
      #
      #: (Reactor, Integer) -> void
      def watch_drain(reactor, index)
        return unless reactor.alive?

        since = reactor.draining_since
        return begin_drain_if_pending(reactor, index) if since.nil?

        timeout = drain_grace
        # Read in this order, so a task started after the drain ended is never taken for one of the drain's.
        return unless reactor.busy? && reactor.draining_since == since

        escalate_drain(reactor, index, since, timeout)
      end

      #: (Reactor, Integer, Float, Float | Integer) -> void
      def escalate_drain(reactor, index, since, timeout)
        elapsed = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) - since
        if elapsed >= 2 * timeout
          replace(reactor, index, since)
        elsif elapsed >= timeout && @stopped_drains[index] != since
          @stopped_drains[index] = since
          reactor.stop_draining_tasks(since)
        end
      end

      #: (Reactor, Integer) -> void
      def begin_drain_if_pending(reactor, index)
        return unless reactor.busy? && (reactor.queued? || @reload_gate.draining?)

        now = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
        return if now - @pending_checked_at[index] < PENDING_CHECK_INTERVAL

        @pending_checked_at[index] = now
        reactor.begin_drain if @reload_gate.reload_pending?
      end

      # Kills a reactor whose tasks would not stop, as `kill` does, and puts a fresh one in its place with the tasks it
      # had not started, unless the executor is shutting down meanwhile. Nothing happens if the drain's tasks finished
      # (or it started reloading) since they were last checked.
      #
      #: (Reactor, Integer, Float) -> void
      def replace(reactor, index, since)
        return unless reactor.hand_over_if_stuck!(since)

        after_abandon = report_errors { @on_replace.call(reactor.running_fibers) }
        abandon(reactor)
        report_errors { after_abandon&.call }
        @mutex.synchronize { install_fresh(index, reactor) if @reactors[index].equal?(reactor) }
      end

      # Puts a fresh reactor in place of one whose loop failed, unless shutting down. Called from the dead reactor's
      # thread as it ends.
      #
      #: (Reactor) -> void
      def replace_crashed(reactor)
        replaced = @mutex.synchronize do
          index = @reactors.index { |candidate| candidate.equal?(reactor) }
          next false if index.nil? || @shutting_down || @pid != ::Process.pid

          install_fresh(index, reactor)
        end
        @on_error.call(Error.new("#{reactor.name} exited unexpectedly and was replaced")) if replaced
      end

      # Puts a fresh reactor at `index` in place of `old`, which no longer runs, with the tasks `old` had not started.
      # Must hold the mutex. False, dropping those tasks, when shutting down.
      #
      #: (Integer, Reactor) -> bool
      def install_fresh(index, old) # rubocop:disable Naming/PredicateMethod
        queued = old.take_queued
        return false if @shutting_down

        fresh = build_reactor(index)
        queued.each { |task, args| fresh.enqueue(task, args) }
        @reactors[index] = fresh
        true
      end

      # Kills the reactor's thread, then hands its fibers to `on_abandon`. A failing hook is reported, and the reactor
      # still counts as exited.
      #
      #: (Reactor) -> void
      def abandon(reactor)
        reactor.abandon(ABANDON_GRACE) { |fibers| @on_abandon.call(fibers) }
      rescue StandardError => error
        @on_error.call(error)
      end

      # Runs the block, reporting (and returning nil for) a StandardError it raises.
      #
      #: [T] () { () -> T } -> T?
      def report_errors
        yield
      rescue StandardError => error
        @on_error.call(error)
        nil
      end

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
