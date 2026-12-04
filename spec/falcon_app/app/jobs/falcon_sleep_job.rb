# frozen_string_literal: true

# Sleeps, then records where it ran for /_stats: the process, the thread, and whether it ran in a non-blocking fiber
# (one under a fiber scheduler, where `sleep` yields to the job's siblings).
class FalconSleepJob < ApplicationJob
  RUNS = Concurrent::Array.new
  RUNNING = Concurrent::AtomicFixnum.new
  PEAK = Concurrent::AtomicFixnum.new

  queue_as :io

  def perform(seconds)
    running = RUNNING.increment
    PEAK.update { |peak| [peak, running].max }
    sleep(seconds)
    RUNS << { pid: Process.pid, thread: Thread.current.name, non_blocking: !Fiber.current.blocking? }
  ensure
    RUNNING.decrement
  end

  def self.stats
    runs = RUNS.dup
    { performed: runs.size, peak_running: PEAK.value, pids: runs.pluck(:pid).uniq,
      threads: runs.pluck(:thread).uniq, non_blocking: runs.pluck(:non_blocking).uniq, }
  end
end
