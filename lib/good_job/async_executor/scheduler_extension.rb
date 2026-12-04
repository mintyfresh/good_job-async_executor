# typed: true
# frozen_string_literal: true

require 'good_job/async_executor/claim_release'
require 'good_job/async_executor/connection_cleanup'
require 'good_job/async_executor/errors'
require 'good_job/async_executor/executor'
require 'good_job/async_executor/multi_scheduler_extension'
require 'good_job/async_executor/reload_gate'

module GoodJob
  module AsyncExecutor
    # Prepended to `GoodJob::Scheduler`. A scheduler given a fiber `async_shape:` runs its tasks on an `Executor`
    # instead of GoodJob's thread pool; everything else about it (polling, caching, task blocks, shutdown) is GoodJob's.
    # Without a fiber shape, nothing changes.
    #
    # While code reloading is enabled, a fiber scheduler's jobs run inside `Rails.application.executor.wrap` rather
    # than GoodJob's `reloader.wrap`, and each reactor holds the reload lock for them (see `ReloadGate`).
    module SchedulerExtension
      LOCK_STRATEGIES_HOLDING_SESSIONS = %i[advisory hybrid].freeze

      #: QueueShape?
      attr_reader :async_shape

      # `async_shape:` is a `QueueShape`. When omitted, the shape `MultiScheduler.from_configuration` parsed for this
      # scheduler's segment, if any, is used.
      #
      #: (untyped, ?async_shape: QueueShape?, **untyped) -> void
      def initialize(performer, async_shape: nil, **options)
        async_shape ||= MultiSchedulerExtension.take_pending_shape(performer.respond_to?(:name) ? performer.name : nil)
        @async_shape = async_shape&.fibers? ? async_shape : nil
        options[:max_threads] = @async_shape.max_concurrency if @async_shape
        super(performer, **options)
      end

      # Whether this scheduler runs its jobs as fibers.
      #
      #: () -> bool
      def fiber_pool?
        !@async_shape.nil?
      end

      # GoodJob's stats, counting fibers as threads, plus `reactors` and `fibers_per_reactor`.
      #
      #: () -> Hash[Symbol, untyped]
      def stats
        fiber_pool? ? super.merge!(executor.stats_extras) : super
      end

    private

      # For a fiber shape, mirrors GoodJob's `create_executor` with the fiber executor in place of the thread pool.
      # It runs again on every restart.
      #
      #: () -> void
      def create_executor
        return super unless fiber_pool?

        shape = @async_shape #: as !nil
        @name = "GoodJob::Scheduler(queues=#{performer.name} max_fibers=#{shape.max_concurrency} " \
                "reactors=#{shape.reactors})"
        @executor_options[:name] = @name
        check_isolation!
        warn_about_lock_strategy
        # The pool gem may have loaded after this gem; it has by the time a fiber pool starts.
        ConnectionCleanup.install_raw_pool_guard

        register_instance
        payload = { performer_name: performer.name, max_threads: shape.max_concurrency, reactors: shape.reactors,
                    fibers_per_reactor: shape.fibers_per_reactor, }
        instrument('scheduler_create_pool', payload) do
          @timer_set = GoodJob::Scheduler::TimerSet.new
          @executor = build_fiber_executor(shape)
        end
      end

      # Kill and drain graces follow the capsule's own `shutdown_timeout` (and `AsyncExecutor.hard_stop_timeout`). A
      # reactor killed and replaced for a reload has its jobs' claims released (see `ClaimRelease`). An invalid
      # `GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT` raises ArgumentError here, not at the first kill.
      #
      #: (QueueShape) -> Executor
      def build_fiber_executor(shape)
        AsyncExecutor.validate_hard_stop_timeout_variable!
        Executor.new(shape:, name: @name,
                     shutdown_timeout: -> { capsule_configuration.shutdown_timeout },
                     on_abandon: ConnectionCleanup.method(:release),
                     on_replace: -> (fibers) { ClaimRelease.prepare(fibers, scheduler: self) },
                     reload_gate: (ReloadGate if ReloadGate.enabled?))
      end

      # GoodJob's `create_task` (unchanged since 4.20), with `Rails.application.executor.wrap` in place of
      # `reloader.wrap` for a fiber shape while reloading is enabled. `reloader.wrap` would reload from inside one job's
      # fiber, while other jobs on the same reactor thread are mid-perform, since the reload lock counts that thread as
      # one holder; the reactor reloads between jobs instead.
      #
      #: (?untyped, ?fanout: bool?) -> void
      def create_task(delay = 0, fanout: false)
        return super unless fiber_pool? && ReloadGate.enabled?

        future = Concurrent::ScheduledTask.new(delay, args: [self, performer], executor:,
                                                      timer_set:) do |thr_scheduler, thr_performer|
          Thread.current.name = Thread.current.name.sub('-worker-', '-thread-') if Thread.current.name
          GoodJob::SafeState[:good_job_scheduler] = thr_scheduler
          Thread.current.priority = -3 if thr_scheduler.lower_thread_priority

          ReloadGate.wrap do
            thr_performer.next do |found|
              thr_scheduler.create_thread({ fanout: }) if found && fanout
            end
          end
        end
        future.add_observer(self, :task_observer)
        future.execute
      end

      # Every job keeps its state (`GoodJob::CurrentThread`, ActiveRecord leases, `Current` attributes) in Rails'
      # isolated execution state, which fibers on one reactor thread would share under thread isolation.
      #
      #: () -> void
      def check_isolation!
        level = ActiveSupport::IsolatedExecutionState.isolation_level
        return if level == :fiber

        raise IsolationError,
              "#{name} runs jobs as fibers, which needs per-fiber state, but the isolation level is " \
              "#{level.inspect}. Set config.active_support.isolation_level = :fiber."
      end

      # Advisory locks are session locks, so each in-flight job holds a database connection for its whole run. Logged
      # once per scheduler, not on every restart.
      #
      #: () -> void
      def warn_about_lock_strategy
        return if @async_lock_strategy_warned

        @async_lock_strategy_warned = true
        strategy = lock_strategy
        return unless LOCK_STRATEGIES_HOLDING_SESSIONS.include?(strategy)

        GoodJob.logger.warn(
          "#{name} runs jobs as fibers under the #{strategy.inspect} lock strategy, whose advisory locks hold a " \
          'database connection for every in-flight job. Consider lock_strategy :skiplocked.'
        )
      end

      # The lock strategy of the capsule this scheduler's performer works for.
      #
      #: () -> Symbol?
      def lock_strategy
        configuration = capsule_configuration
        configuration.respond_to?(:lock_strategy) ? configuration.lock_strategy : :advisory
      end

      # The configuration of the capsule this scheduler's performer works for, as GoodJob's performer reads it, or the
      # global one for a performer without a capsule.
      #
      #: () -> GoodJob::Configuration
      def capsule_configuration
        capsule = performer.instance_variable_get(:@capsule)
        capsule.respond_to?(:configuration) ? capsule.configuration : GoodJob.configuration
      end
    end
  end
end
