# typed: true
# frozen_string_literal: true

require 'active_support/core_ext/object/blank'
require 'good_job/async_executor/queue_shape'

module GoodJob
  module AsyncExecutor
    # One `;` segment of the queue string GoodJob builds this process's schedulers from, read as GoodJob reads it: the
    # whole segment (`source`), its queue list before the first `:` (`queue_name`, as GoodJob names the scheduler's
    # performer) and its count as a `QueueShape`.
    #
    # The one parser behind both `MultiSchedulerExtension` and the sizing helpers (`AsyncExecutor.worker_pools`), so
    # what they report can never differ from what is built.
    QueueSegment = Data.define(:source, :queue_name, :shape) do
      class << self
        # Every segment, in the order GoodJob builds their schedulers. Pipe-delimited subprocess pools are flattened,
        # as GoodJob's `MultiScheduler` flattens them in-process.
        #
        #: (GoodJob::Configuration) -> Array[QueueSegment]
        def all(configuration)
          queue_string(configuration).split(';').map(&:strip).map { |segment| parse(segment, configuration) }
        end

      private

        #: (GoodJob::Configuration) -> String
        def queue_string(configuration)
          if configuration.respond_to?(:flattened_queue_string)
            configuration.flattened_queue_string
          else
            configuration.queue_string
          end
        end

        #: (String, GoodJob::Configuration) -> QueueSegment
        def parse(segment, configuration)
          queue_name, count = segment.split(':').values_at(0, 1).map { |part| part&.strip.presence }
          # `max_threads` exists in every supported GoodJob version (later ones alias it to `threads`).
          default_threads = configuration.max_threads
          begin
            shape = QueueShape.parse(count, default_threads:)
          rescue ArgumentError => error
            raise ArgumentError, "Invalid queue segment #{segment.inspect}: #{error.message}"
          end
          new(source: segment, queue_name:, shape:)
        end
      end

      # The segment as GoodJob should see it: a fiber count is replaced by its total (`io:5x100f` becomes `io:500`), so
      # GoodJob sizes the scheduler for every fiber. Thread segments are unchanged.
      #
      #: () -> String
      def shaped
        return source unless shape.fibers?

        "#{queue_name}:#{shape.max_concurrency}"
      end
    end
  end
end
