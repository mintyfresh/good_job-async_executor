# typed: true
# frozen_string_literal: true

require 'delegate'
require 'good_job/async_executor/errors'
require 'good_job/async_executor/queue_segment'

module GoodJob
  module AsyncExecutor
    # Prepended to `GoodJob::MultiScheduler`'s singleton class. Reads each `;` segment's count as a `QueueShape`
    # before GoodJob does, so `Mf` and `NxMf` become fiber pools instead of being read by `to_i` as thread counts.
    #
    # GoodJob still builds every scheduler itself, from the queue string with each fiber count replaced by its total
    # (`io:5x100f` becomes `io:500`). Each fiber segment's shape reaches its `Scheduler.new` as `async_shape:`: GoodJob
    # builds the schedulers in segment order, in this fiber, so they take the shapes in that order (see
    # `SchedulerExtension#initialize`), each checked against its scheduler's queues.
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
        # Runs the block with one `[queue name, shape]` pair pending per segment (nil shape for thread segments), for
        # the schedulers GoodJob builds in this fiber to take in order. Raises if any is left untaken. An outer call's
        # pairs are put back afterwards.
        #
        #: [T] (Array[[String?, QueueShape?]]) { () -> T } -> T
        def with_pending_shapes(pairs)
          outer = Thread.current[PENDING_SHAPES]
          Thread.current[PENDING_SHAPES] = pairs.dup
          result = yield
          left = Thread.current[PENDING_SHAPES]
          if left.any?
            raise Error, "GoodJob built no scheduler for queues=#{left.map(&:first).join(', ')}, so its fiber shape " \
                         'was not applied'
          end
          result
        ensure
          Thread.current[PENDING_SHAPES] = outer
        end

        # The shape for the scheduler GoodJob is building for `queue_name`, while `with_pending_shapes` runs; nil
        # otherwise. Raises if GoodJob builds its schedulers in any other order than the segments, rather than give a
        # fiber shape to the wrong one (or none, silently running a fiber segment on threads).
        #
        #: (String?) -> QueueShape?
        def take_pending_shape(queue_name)
          pending = Thread.current[PENDING_SHAPES] or return

          if pending.empty?
            raise Error, "GoodJob built more schedulers than segments, the last for queues=#{queue_name}"
          end

          expected_queue_name, shape = pending.shift
          unless expected_queue_name == queue_name
            raise Error, "GoodJob built a scheduler for queues=#{queue_name.inspect} where " \
                         "queues=#{expected_queue_name.inspect} was expected, so fiber shapes would be misapplied"
          end

          shape
        end
      end

      #: (GoodJob::Configuration, **untyped) -> GoodJob::MultiScheduler
      def from_configuration(configuration, **)
        segments = QueueSegment.all(configuration)
        return super unless segments.any? { |segment| segment.shape.fibers? }

        queue_string = segments.map(&:shaped).join(';')
        pairs = segments.map { |segment| [segment.queue_name, (segment.shape if segment.shape.fibers?)] }
        MultiSchedulerExtension.with_pending_shapes(pairs) do
          super(ShapedConfiguration.new(configuration, queue_string), **)
        end
      end
    end
  end
end
