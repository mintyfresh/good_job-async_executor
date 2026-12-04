# typed: true
# frozen_string_literal: true

module GoodJob
  module AsyncExecutor
    # How long, by default, `kill` gives jobs it told to stop before it kills their reactors.
    DEFAULT_HARD_STOP_TIMEOUT = 5.0

    # The environment variable read for `hard_stop_timeout` while it is not set in code.
    HARD_STOP_TIMEOUT_VARIABLE = 'GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT'

    @hard_stop_timeout = nil

    class << self
      # Seconds a fiber pool's `kill` waits, after sending `Async::Stop` to the jobs still running, before it kills
      # their reactors and closes their connections. GoodJob's `shutdown_timeout` is the wait before that, for jobs to
      # finish; a non-negative `shutdown_timeout` shorter than this one bounds this wait too. Like Resque's
      # RESQUE_TERM_TIMEOUT after RESQUE_PRE_SHUTDOWN_TIMEOUT.
      #
      # Set in code, or else read from `GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT`, or else `DEFAULT_HARD_STOP_TIMEOUT`.
      # Read at each kill, so a change takes effect on the next one.
      #
      #: () -> (Float | Integer)
      def hard_stop_timeout
        @hard_stop_timeout || hard_stop_timeout_from_environment || DEFAULT_HARD_STOP_TIMEOUT
      end

      # Sets `hard_stop_timeout`: a finite number of seconds, zero or more, or nil to go back to the environment
      # variable or the default. Untyped, so a wrong value raises ArgumentError rather than a type error.
      #
      #: (untyped) -> void
      def hard_stop_timeout=(seconds)
        unless seconds.nil? || valid_timeout?(seconds)
          raise ArgumentError, "hard_stop_timeout must be a finite number of seconds, 0 or more, got #{seconds.inspect}"
        end

        @hard_stop_timeout = seconds
      end

      # Raises ArgumentError naming the environment variable when it holds an invalid value, so a bad value fails when a
      # fiber pool is built rather than at the first kill. A blank or unset variable is fine.
      #
      #: () -> void
      def validate_hard_stop_timeout_variable!
        hard_stop_timeout_from_environment
      end

    private

      #: () -> Float?
      def hard_stop_timeout_from_environment
        value = ENV.fetch(HARD_STOP_TIMEOUT_VARIABLE, nil)
        return if value.nil? || value.strip.empty?

        seconds = Float(value, exception: false)
        return seconds if valid_timeout?(seconds)

        raise ArgumentError,
              "#{HARD_STOP_TIMEOUT_VARIABLE} must be a finite number of seconds, 0 or more, got #{value.inspect}"
      end

      #: (untyped) -> bool
      def valid_timeout?(seconds)
        seconds.is_a?(Numeric) && seconds.real? && seconds.finite? && !seconds.negative?
      end
    end
  end
end
