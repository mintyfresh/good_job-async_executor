# frozen_string_literal: true

require 'rails_helper'

RSpec.describe 'Fiber pools in each execution mode' do
  include GoodJobHelpers

  # The scheduler log line the gem prints for a fiber pool.
  def scheduler_started(queues, fibers)
    /started scheduler with queues=#{Regexp.escape(queues)} max_fibers=#{fibers} /
  end

  # GoodJob's log line once a notifier can be woken by NOTIFY.
  let(:listening) { /Notifier subscribed with LISTEN/ }

  def finished_count
    GoodJob::Job.finished.count
  end

  describe ':external, through the good_job CLI' do
    it 'runs 100 sleep jobs at once on the fiber pool' do
      GoodJobCli.run('--queues=io:100f;*:2') do |cli|
        cli.wait_for_output(scheduler_started('io', 100))
        cli.wait_for_output(listening)
        # A first batch pays the subprocess's one-time costs (I18n, and authenticating up to 100 new connections, which
        # serialises on the reactor thread), so the timed batch measures running jobs concurrently.
        enqueue_all(Array.new(100) { SleepJob.new(0.1) })
        wait_until(timeout: 15) { finished_count == 100 && cli.job_log(:sleep).size == 100 }

        started = now
        enqueue_all(Array.new(100) { SleepJob.new(0.5) })
        wait_until(timeout: 15) { finished_count == 200 }
        elapsed = now - started
        report_timing(format('CLI io:100f: 100 x 0.5s sleep jobs in %<elapsed>.2fs', elapsed:))

        expect(elapsed).to be < 5
        expect(cli.job_log(:sleep).pluck(:thread)).to include(a_string_including('-reactor-'))
      end
    end

    it 'runs both pipe-delimited pools in their own subprocesses' do
      GoodJobCli.run('--queues=io:50f|*:2') do |cli|
        cli.wait_for_output(scheduler_started('io', 50))
        cli.wait_for_output(/started scheduler with queues=\* max_threads=2\./)
        cli.wait_for_output(listening, count: 2)

        enqueue_all(Array.new(50) { SleepJob.new(0.2) } + Array.new(5) { CpuJob.new })
        wait_until(timeout: 30) { finished_count == 55 && cli.job_log.size == 55 }

        fiber_runs = cli.job_log(:sleep).select { |entry| entry[:thread].include?('-reactor-') }
        thread_runs = cli.job_log(:cpu)
        expect(fiber_runs).not_to be_empty
        expect(thread_runs.pluck(:thread)).to all(include('queues=* max_threads=2'))
        expect(fiber_runs.pluck(:pid).uniq.size).to eq(1)
        expect(thread_runs.pluck(:pid).uniq.size).to eq(1)
        expect(fiber_runs.first[:pid]).not_to eq(thread_runs.first[:pid])
        expect(fiber_runs.first[:pid]).not_to eq(cli.pid)
      end
    end
  end

  describe ':inline' do
    it 'accepts a fiber queue string and runs the job in the caller' do
      good_job_configuration(execution_mode: :inline, queues: 'io:100f')
      ActiveJob::Base.queue_adapter = GoodJob::Adapter.new(execution_mode: :inline)
      caller_fiber = Fiber.current

      ran_in = nil
      allow(JobLog).to receive(:record).and_wrap_original do |original, *args, **details|
        ran_in = [Thread.current, Fiber.current]
        original.call(*args, **details)
      end
      SleepJob.perform_later(0)

      expect(ran_in).to eq([Thread.current, caller_fiber])
      expect(GoodJob::Job.finished.count).to eq(1)
      expect(GoodJob::Capsule.instances).to all(satisfy { |capsule| !capsule.running? })
    end
  end

  describe 'a process mixing fiber and thread pools' do
    it 'runs fiber segment jobs only on reactor threads and thread segment jobs never on them' do
      enqueue_all(Array.new(20) { SleepJob.new(0.05) } + Array.new(20) { CpuJob.new })
      start_capsule(queues: 'io:50f;cpu:2', lock_strategy: :skiplocked)

      wait_until(timeout: 10) { JobLog.of(:sleep).size == 20 && JobLog.of(:cpu).size == 20 }

      expect(JobLog.of(:sleep).pluck(:thread)).to all(match(/-reactor-\d+\z/))
      expect(JobLog.of(:cpu).pluck(:thread)).to all(satisfy { |name| name.to_s.exclude?('-reactor-') })
    end
  end
end
