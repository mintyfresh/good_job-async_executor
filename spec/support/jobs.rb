# frozen_string_literal: true

# What test jobs did, read by the specs that run them.
module JobLog
  ENTRIES = Concurrent::Array.new

  class << self
    #: (Symbol, **untyped) -> void
    def record(kind, **details)
      ENTRIES << { kind:, thread: Thread.current.name, **details }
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
# its reactor stops it. Run again (picked up after the kill), it returns at once.
class StuckJob < ApplicationJob
  queue_as :io

  def perform(lock_key)
    if JobLog.of(:stuck).any?
      JobLog.record(:stuck_rerun)
      return
    end

    ActiveRecord::Base.lease_connection.execute("SELECT pg_advisory_lock(#{Integer(lock_key)})")
    JobLog.record(:stuck, fiber: Fiber.current)
    loop { nil }
  end
end
