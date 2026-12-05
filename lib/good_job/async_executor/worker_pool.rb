# typed: true
# frozen_string_literal: true

require 'good_job/async_executor/queue_segment'

module GoodJob
  module AsyncExecutor
    # One scheduler GoodJob builds from the queue string: the queues it runs and how it runs them (`shape`).
    #
    # `queues` is the segment's comma-separated queue list, each name stripped and without the `+` that orders them.
    # GoodJob's other tokens are kept as written: `*` (every queue) and a leading `-` (every queue but these, on the
    # first name only, eg. `["-mice", "elephants"]`). A segment with no queue list (`:5`) still gets a scheduler from
    # GoodJob, so it is a pool with no queues and counts towards the totals.
    WorkerPool = Data.define(:queues, :shape) do
      class << self
        #: (QueueSegment) -> WorkerPool
        def from_segment(segment)
          queues = segment.queue_name.to_s.split(',').map { |queue| queue.strip.delete_prefix('+') }
          new(queues:, shape: segment.shape)
        end
      end

      #: () -> bool
      def threads?
        !shape.fibers?
      end

      #: () -> bool
      def fibers?
        shape.fibers?
      end

      # The most jobs this pool runs at once: its threads, or all its fibers.
      #
      #: () -> Integer
      def concurrency
        shape.max_concurrency
      end
    end

    class << self
      # The worker pools this process runs, one per `;` segment, read exactly as `MultiScheduler.from_configuration`
      # reads them (the same parser), without building anything or touching the database. Safe in an ERB
      # `database.yml`. Raises ArgumentError for an invalid count, as booting would.
      #
      # Pipe-delimited subprocess pools (`a:5|b:10f`) are flattened, as GoodJob flattens them for one process, so these
      # are every pool's schedulers. For one subprocess's pools, pass its configuration
      # (`configuration.subprocess_configs[index]`).
      #
      #: (?GoodJob::Configuration) -> Array[WorkerPool]
      def worker_pools(configuration = GoodJob.configuration)
        QueueSegment.all(configuration).map { |segment| WorkerPool.from_segment(segment) }
      end

      # Job-running threads in thread pools. Reactor threads are not counted (see `worker_reactor_threads_count`).
      #
      #: (?GoodJob::Configuration) -> Integer
      def worker_threads_count(configuration = GoodJob.configuration)
        worker_pools(configuration).select(&:threads?).sum(&:concurrency)
      end

      # Fibers across every fiber pool.
      #
      #: (?GoodJob::Configuration) -> Integer
      def worker_fibers_count(configuration = GoodJob.configuration)
        worker_pools(configuration).select(&:fibers?).sum(&:concurrency)
      end

      # Reactor threads across every fiber pool (`500f` has 1, `5x100f` has 5): with `worker_threads_count`, the
      # threads the worker pools start.
      #
      #: (?GoodJob::Configuration) -> Integer
      def worker_reactor_threads_count(configuration = GoodJob.configuration)
        worker_pools(configuration).select(&:fibers?).sum { |pool| pool.shape.reactors }
      end

      # The most jobs in flight at once, threads plus fibers, and so the most ActiveRecord connection leases running
      # jobs can hold at once. Size the ActiveRecord pool with this, not with a thread count.
      #
      #: (?GoodJob::Configuration) -> Integer
      def worker_concurrency(configuration = GoodJob.configuration)
        worker_pools(configuration).sum(&:concurrency)
      end
    end
  end
end
