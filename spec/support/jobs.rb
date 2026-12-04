# frozen_string_literal: true

# What test jobs did, read by the specs that run them.
module JobLog
  ENTRIES = Concurrent::Array.new

  # Set by `GoodJobCli` for `good_job start` subprocesses, which print each entry for the spec to read.
  PRINT = ENV['GOOD_JOB_ASYNC_EXECUTOR_TEST_JOBS'].present?

  class << self
    #: (Symbol, **untyped) -> void
    def record(kind, **details)
      ENTRIES << { kind:, thread: Thread.current.name, **details }
      $stdout.puts("JOB_LOG #{kind} pid=#{Process.pid} thread=#{Thread.current.name}") if PRINT
    end

    #: (Symbol) -> Array[Hash[Symbol, untyped]]
    def of(kind)
      ENTRIES.select { |entry| entry[:kind] == kind }
    end

    #: () -> void
    def clear
      ENTRIES.clear
    end
  end
end

class SleepJob < ApplicationJob
  queue_as :io

  def perform(seconds)
    sleep(seconds)
    JobLog.record(:sleep)
  end
end

class CpuJob < ApplicationJob
  queue_as :cpu

  def perform
    JobLog.record(:cpu)
  end
end

# The first time it runs, takes a session advisory lock of its own, then spins without ever yielding, so only killing
# its reactor (or thread) stops it. It records the database session it locked on. Run again (picked up after the
# kill), it returns at once.
class StuckJob < ApplicationJob
  queue_as :io

  class << self
    # Set by specs once they are done, so a loop nothing killed ends instead of spinning on. A plain attribute, as
    # a lock could yield to the fiber scheduler.
    attr_accessor :released
  end

  def perform(lock_key)
    if JobLog.of(:stuck).any?
      JobLog.record(:stuck_rerun)
      return
    end

    connection = ActiveRecord::Base.lease_connection
    connection.execute("SELECT pg_advisory_lock(#{Integer(lock_key)})")
    JobLog.record(:stuck, fiber: Fiber.current, pid: connection.select_value('SELECT pg_backend_pid()'))
    nil until StuckJob.released
  end
end

# Sleeps on its first run, long enough for shutdown to interrupt it. Run again (picked up after the interruption), it
# returns at once.
class NapJob < ApplicationJob
  queue_as :io

  def perform(seconds)
    if JobLog.of(:nap).any? { |entry| entry[:job_id] == job_id }
      JobLog.record(:nap_rerun, job_id:)
      return
    end

    JobLog.record(:nap, job_id:)
    sleep(seconds)
  end
end

# Per-job state a job sets and reads back, to show fibers on one reactor never share it.
class JobCurrent < ActiveSupport::CurrentAttributes
  attribute :marker
end

# Sets its own `JobCurrent.marker`, waits until `peers` jobs (itself included) have started, so they are all in flight
# at once, then reads the marker and GoodJob's current job back.
class StateJob < ApplicationJob
  queue_as :io

  def perform(marker, peers)
    JobCurrent.marker = marker
    before = [JobCurrent.marker, GoodJob::CurrentThread.job&.active_job_id]
    JobLog.record(:state_started, marker:)
    500.times do
      break if JobLog.of(:state_started).size >= peers

      sleep 0.01
    end
    after = [JobCurrent.marker, GoodJob::CurrentThread.job&.active_job_id]
    JobLog.record(:state, marker:, job_id:, before:, after:, overlapped: JobLog.of(:state_started).size >= peers)
  end
end

# At most one runs at a time; it records when it ran.
class LimitedJob < ApplicationJob
  include GoodJob::ActiveJobExtensions::Concurrency

  queue_as :io
  # Deprecated in favour of labelled rules, but still the API most apps use.
  GoodJob.deprecator.silence { good_job_control_concurrency_with(perform_limit: 1, key: 'limited_job') }

  def perform(seconds)
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    sleep(seconds)
    JobLog.record(:limited, started:, finished: Process.clock_gettime(Process::CLOCK_MONOTONIC))
  end
end

# Raises on its first attempt and succeeds on the retry.
class FlakyJob < ApplicationJob
  queue_as :io
  retry_on RuntimeError, wait: 0, attempts: 2

  def perform
    JobLog.record(:flaky, attempt: executions)
    raise 'flaky failure' if executions == 1
  end
end

class BatchCallbackJob < ApplicationJob
  queue_as :io

  def perform(_batch, params)
    JobLog.record(:batch_callback, event: params[:event])
  end
end

class CronProbeJob < ApplicationJob
  queue_as :io

  def perform
    JobLog.record(:cron)
  end
end

# Runs a query, sleeps, then runs another, so its database connection is idle in between.
class QueryJob < ApplicationJob
  queue_as :io

  def perform(seconds)
    ActiveRecord::Base.lease_connection.select_value('SELECT 1')
    sleep(seconds)
    ActiveRecord::Base.lease_connection.select_value('SELECT 1')
    JobLog.record(:query)
  end
end
