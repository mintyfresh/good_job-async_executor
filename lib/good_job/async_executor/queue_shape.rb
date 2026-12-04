# typed: true
# frozen_string_literal: true

require 'active_support/core_ext/object/blank'

module GoodJob
  module AsyncExecutor
    # How a queue group runs jobs: on plain threads, or as fibers across one or more reactor threads.
    #
    # Parsed from GoodJob's queue count string: `"5"` is five threads, `"500f"` is 500 fibers on one reactor and
    # `"5x100f"` is 100 fibers on each of five reactors.
    class QueueShape < Data.define(:threads, :reactors, :fibers_per_reactor)
      # Case-insensitive, so `100F` is refused too rather than read by `to_i` as 100 threads.
      FIBER_SUFFIX = /\A\s*(?:\d+x)?\d+f\s*\z/i
      SHAPE = /\A(?:(?<threads>\d+)|(?:(?<reactors>\d+)x)?(?<fibers>\d+)f)\z/

      class << self
        #: (String?, default_threads: Integer) -> QueueShape
        def parse(count_string, default_threads:)
          return new(threads: default_threads, reactors: nil, fibers_per_reactor: nil) if count_string.blank?

          match = SHAPE.match(count_string) or raise ArgumentError, "Invalid queue shape: #{count_string.inspect}"

          build(match, count_string)
        end

        # Fiber suffixes only make sense in a queue string, so settings that take a plain number reject them.
        #
        #: (untyped, setting: String) -> nil
        def reject_fiber_suffix!(value, setting:)
          return unless FIBER_SUFFIX.match?(value.to_s)

          raise ArgumentError, "#{setting} does not support fiber counts: #{value.inspect}"
        end

      private

        #: (MatchData, String) -> QueueShape
        def build(match, input)
          if match[:threads]
            threads = Integer(match[:threads], 10)
            unless threads.positive?
              raise ArgumentError,
                    "Invalid queue shape: #{input.inspect} (must be greater than zero)"
            end

            return new(threads:, reactors: nil, fibers_per_reactor: nil)
          end

          reactors = match[:reactors] ? Integer(match[:reactors], 10) : 1
          fibers = Integer(match[:fibers], 10)
          unless reactors.positive? && fibers.positive?
            raise ArgumentError, "Invalid queue shape: #{input.inspect} (must be greater than zero)"
          end

          new(threads: nil, reactors:, fibers_per_reactor: fibers)
        end
      end

      #: () -> bool
      def fibers?
        !reactors.nil?
      end

      #: () -> Integer
      def max_concurrency
        fibers? ? reactors * fibers_per_reactor : threads
      end
    end
  end
end
