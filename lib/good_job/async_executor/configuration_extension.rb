# typed: true
# frozen_string_literal: true

require 'good_job/async_executor/queue_shape'

module GoodJob
  module AsyncExecutor
    # Prepended to `GoodJob::Configuration`. Fiber counts belong in the queue string only: GoodJob reads the default
    # thread count with `to_i`, so `GOOD_JOB_THREADS=100f` would silently mean 100 threads. It raises instead.
    module ConfigurationExtension
      # Each default thread count setting: its option and `config.good_job` key, and its environment variable.
      THREAD_SETTINGS = { threads: 'GOOD_JOB_THREADS', max_threads: 'GOOD_JOB_MAX_THREADS' }.freeze

      #: () -> Integer
      def threads
        reject_fiber_thread_counts!
        super
      end

      #: () -> Integer
      def max_threads
        reject_fiber_thread_counts!
        super
      end

    private

      #: () -> void
      def reject_fiber_thread_counts!
        THREAD_SETTINGS.each do |key, env_var|
          QueueShape.reject_fiber_suffix!(options[key], setting: "The `#{key}:` option (--#{key.to_s.dasherize})")
          QueueShape.reject_fiber_suffix!(rails_config[key], setting: "config.good_job.#{key}")
          QueueShape.reject_fiber_suffix!(env[env_var], setting: env_var)
        end
      end
    end
  end
end
