# typed: true
# frozen_string_literal: true

require 'delegate'
require 'good_job/async_executor/queue_shape'

module GoodJob
  module AsyncExecutor
    # Prepended to `GoodJob::MultiScheduler`'s singleton class. Reads each `;` segment's count as a `QueueShape`
    # before GoodJob does, so `Mf` and `NxMf` become fiber pools instead of being read by `to_i` as thread counts.
    #
    # GoodJob still builds every scheduler itself, from the queue string with each fiber count replaced by its total
    # (`io:5x100f` becomes `io:500`). Each fiber segment's shape reaches its `Scheduler.new` as `async_shape:`: GoodJob
    # builds the schedulers in segment order, in this fiber, so they take the shapes in that order (see
    # `SchedulerExtension#initialize`).
    module MultiSchedulerExtension
      PENDING_SHAPES = :good_job_async_executor_pending_shapes

      # The queue string GoodJob parses, with every fiber count replaced by its total.
      class ShapedConfiguration < SimpleDelegator
        #: (GoodJob::Configuration, String) -> void
        def initialize(configuration, queue_string)
          super(configuration)
          @queue_string = queue_string
        end

        #: () -> String
        def flattened_queue_string
          @queue_string
        end

        #: String
        attr_reader :queue_string
      end

      class << self
        # The shape of the next scheduler GoodJob builds in this fiber, while `from_configuration` runs. Nil
        # otherwise, and for thread segments.
        #
        #: () -> QueueShape?
        def take_pending_shape
          Thread.current[PENDING_SHAPES]&.shift
        end
      end

      #: (GoodJob::Configuration, **untyped) -> GoodJob::MultiScheduler
      def from_configuration(configuration, **)
        segments = queue_segments(configuration)
        shapes = segments.map { |segment| segment_shape(segment, configuration) }
        return super unless shapes.any?(&:fibers?)

        queue_string = segments.zip(shapes).map { |segment, shape| shaped_segment(segment, shape) }.join(';')
        begin
          Thread.current[PENDING_SHAPES] = shapes.map { |shape| shape if shape.fibers? }
          super(ShapedConfiguration.new(configuration, queue_string), **)
        ensure
          Thread.current[PENDING_SHAPES] = nil
        end
      end

    private

      # Split as GoodJob splits them. Pipe-delimited subprocess pools are flattened, as GoodJob does in-process.
      #
      #: (GoodJob::Configuration) -> Array[String]
      def queue_segments(configuration)
        if configuration.respond_to?(:flattened_queue_string)
          queue_string = configuration.flattened_queue_string
        else
          queue_string = configuration.queue_string
        end
        queue_string.split(';').map(&:strip)
      end

      #: (String, GoodJob::Configuration) -> QueueShape
      def segment_shape(segment, configuration)
        count = segment.split(':')[1]&.strip.presence
        # `max_threads` exists in every supported GoodJob version (later ones alias it to `threads`).
        default_threads = configuration.max_threads
        begin
          QueueShape.parse(count, default_threads:)
        rescue ArgumentError => error
          raise ArgumentError, "Invalid queue segment #{segment.inspect}: #{error.message}"
        end
      end

      #: (String, QueueShape) -> String
      def shaped_segment(segment, shape)
        return segment unless shape.fibers?

        "#{segment.split(':').first.strip}:#{shape.max_concurrency}"
      end
    end
  end
end
