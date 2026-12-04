# frozen_string_literal: true

# Runs GoodJob in-process for one example, with its own configuration, and puts every global it touched back.
module GoodJobHelpers
  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # Prints a measurement in the spec output when REPORT_TIMINGS is set, so timing assertions' margins can be checked.
  def report_timing(message)
    RSpec.configuration.reporter.message("  #{message}") if ENV['REPORT_TIMINGS']
  end

  # Polls until the block is truthy, failing after the timeout.
  def wait_until(timeout: 5)
    deadline = now + timeout
    until yield
      raise 'Timed out waiting for condition' if now > deadline

      sleep 0.01
    end
  end

  # A configuration for the example, made the global one until the example ends.
  def good_job_configuration(**options)
    configuration = GoodJob::Configuration.new(
      { execution_mode: :async, enable_cron: false, poll_interval: 1, shutdown_timeout: 1, **options }
    )
    GoodJob.configuration = configuration
  end

  # Starts a capsule with the example's configuration. It is the only capsule `GoodJob.restart` sees.
  def start_capsule(**options)
    capsule = GoodJob::Capsule.new(configuration: good_job_configuration(**options))
    capsule.start
    capsule
  end

  # Enqueues without running anything in the caller, for a capsule to pick up.
  def enqueue_all(jobs)
    ActiveJob.perform_all_later(jobs)
  end

  # Runs the example with no other capsule registered, enqueueing for capsules to pick up, then shuts down whatever
  # it started and puts GoodJob's globals back.
  def isolate_good_job
    saved = [GoodJob.configuration, GoodJob::Capsule.instances.dup, ActiveJob::Base.queue_adapter]
    GoodJob::Capsule.instances.clear
    ActiveJob::Base.queue_adapter = GoodJob::Adapter.new(execution_mode: :external)
    JobLog.clear
    GoodJob::Job.delete_all
    yield
  ensure
    GoodJob::Capsule.instances.each { |capsule| capsule.shutdown(timeout: 5) }
    GoodJob.prune
    GoodJob.configuration, capsules, ActiveJob::Base.queue_adapter = saved
    GoodJob::Capsule.instances.replace(capsules)
    GoodJob::Job.delete_all
  end

  def self.included(base)
    base.class_eval do
      self.use_transactional_tests = false if respond_to?(:use_transactional_tests=)

      around(:each) { |example| isolate_good_job { example.run } }
    end
  end
end
