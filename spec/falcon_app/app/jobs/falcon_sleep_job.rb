# frozen_string_literal: true

# Sleeps, then records where it ran for /_stats: the process, the thread, and whether it ran in a non-blocking fiber
# (one under a fiber scheduler, where `sleep` yields to the job's siblings).
#
# With `barrier`, it first sleeps in short steps until `release!` (POST /release), so every such job can be held
# running at once whatever the machine's speed.
class FalconSleepJob < ApplicationJob
  RUNS = Concurrent::Array.new
  RUNNING = Concurrent::AtomicFixnum.new
  PEAK = Concurrent::AtomicFixnum.new
  RELEASED = Concurrent::AtomicBoolean.new
  BARRIER_STEP = 0.02
  BARRIER_TIMEOUT = 60

  queue_as :io

  def perform(seconds, barrier: false)
    running = RUNNING.increment
    PEAK.update { |peak| [peak, running].max }
    wait_for_release if barrier
    sleep(seconds)
    RUNS << { pid: Process.pid, thread: Thread.current.name, non_blocking: !Fiber.current.blocking? }
  ensure
    RUNNING.decrement
  end

  def self.release!
    RELEASED.make_true
  end

  def self.stats
    runs = RUNS.dup
    { performed: runs.size, running: RUNNING.value, peak_running: PEAK.value, pids: runs.pluck(:pid).uniq,
      threads: runs.pluck(:thread).uniq, non_blocking: runs.pluck(:non_blocking).uniq, }
  end

private

  # Yields to sibling jobs and the server between checks; the timeout only keeps an abandoned burst from hanging.
  def wait_for_release
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + BARRIER_TIMEOUT
    sleep(BARRIER_STEP) until RELEASED.true? || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
  end
end
