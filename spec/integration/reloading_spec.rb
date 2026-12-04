# frozen_string_literal: true

require 'tmpdir'

# Development code reloading under fiber pools.
#
# Reloading is set up when the app boots, so these examples run in a process of their own, booted in the dummy app's
# `reloading` environment (`config.enable_reloading = true`), with a reloadable job class in a temporary autoload
# directory the examples rewrite. Run as part of the suite, this file only starts that process and checks that every
# example in it passed, beside an example of its own showing that without reloading the reload lock is never touched.
RELOADABLE_DIR_VARIABLE = 'GOOD_JOB_ASYNC_EXECUTOR_RELOADABLE_DIR'

if ENV[RELOADABLE_DIR_VARIABLE]
  ENV['RAILS_ENV'] = 'reloading'
  require 'rails_helper'

  # What `ReloadProbeJob` (written by the examples, and reloaded) does. It lives here, outside the reloadable code,
  # so it survives reloads. Each entry records the version of the class the job runs as, and whether the job's
  # constant was still loaded (not unloaded by a reload) before and after it slept.
  module ReloadProbe
    SOURCE = <<~RUBY
      class ReloadProbeJob < ApplicationJob
        VERSION = %<version>d

        queue_as :io

        def perform(mode, *args)
          ReloadProbe.perform(self, mode, *args)
        end
      end
    RUBY

    class << self
      # Lets a spinning job return, so a failed example leaves nothing spinning.
      attr_accessor :released

      def path
        File.join(ENV.fetch(RELOADABLE_DIR_VARIABLE), 'reload_probe_job.rb')
      end

      # Writes the job class with this version, for Rails' file watcher to notice.
      def write(version)
        File.write(path, format(SOURCE, version:))
      end

      def loaded?
        Object.const_defined?(:ReloadProbeJob, false) && Object.autoload?(:ReloadProbeJob).nil?
      end

      def now
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def perform(job, mode, *args)
        if JobLog.of(:probe_started).any? { |entry| entry[:job_id] == job.job_id }
          return JobLog.record(:probe_rerun, job_id: job.job_id, own_version: job.class::VERSION)
        end

        JobLog.record(:probe_started, job_id: job.job_id, mode:, own_version: job.class::VERSION, at: now)
        public_send(mode, job, *args)
      end

      # Whether this thread holds the reload lock exclusively, as it does to unload.
      def unloading_here?
        ActiveSupport::Dependencies.interlock.raw_state { |threads| threads.dig(Thread.current, :exclusive) } == true
      end

      # Sleeps, then reports what it saw before and after, and whether its own thread (where a reload from another
      # job's fiber would run) took the lock to unload meanwhile.
      def nap(job, seconds)
        loaded_before = loaded?
        sleep(seconds)
        loaded_after = loaded?
        unloading_after = unloading_here?
        current = Object.const_get(:ReloadProbeJob)
        JobLog.record(:probe_nap, job_id: job.job_id, loaded_before:, loaded_after:, unloading_after:, at: now,
                                  own_version: job.class::VERSION, current_version: current::VERSION,
                                  same_class: current.equal?(job.class))
      end

      def quick(job)
        JobLog.record(:probe_quick, job_id: job.job_id, own_version: job.class::VERSION, at: now)
      end

      # Loops, yielding, until stopped (or released).
      def spin(_job)
        sleep 0.01 until released
      ensure
        JobLog.record(:probe_spin_ended, at: now)
      end

      # Loops without ever yielding until its reactor is killed (or it is released).
      def spin_hard(_job)
        nil until released
      ensure
        JobLog.record(:probe_spin_ended, at: now)
      end
    end
  end

  RSpec.describe 'Development code reloading under a fiber pool' do
    include GoodJobHelpers

    let(:interlock) { ActiveSupport::Dependencies.interlock }

    around :each do |example|
      ReloadProbe.released = false
      ReloadProbe.write(1)
      Rails.application.reloader.reload!
      example.run
    ensure
      ReloadProbe.released = true
    end

    def probe(mode, *args)
      ReloadProbeJob.new(mode.to_s, *args)
    end

    # Every thread holding the reload lock in shared mode.
    def sharers
      interlock.raw_state do |threads|
        threads.filter_map { |thread, state| "#{thread.name} (#{thread.status})" if state[:sharing].positive? }
      end
    end

    # Reloads from another thread as a web request does, and returns when it finished, or nil if it hung.
    def web_request_reload(timeout:)
      request = Thread.new do
        Rails.application.reloader.wrap { nil }
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end
      request.join(timeout)&.value
    ensure
      request&.kill
    end

    it 'reloads changed code once in-flight jobs finish: they end on the old code, later jobs run the new',
       :aggregate_failures do
      start_capsule(queues: 'io:10f')
      enqueue_all(Array.new(3) { probe(:nap, 0.6) })
      wait_until { JobLog.of(:probe_started).size == 3 }

      ReloadProbe.write(2)
      enqueue_all(Array.new(3) { probe(:quick) })
      wait_until(timeout: 10) { JobLog.of(:probe_nap).size == 3 && JobLog.of(:probe_quick).size == 3 }

      naps = JobLog.of(:probe_nap)
      quick = JobLog.of(:probe_quick)
      expect(naps).to all(include(loaded_before: true, loaded_after: true, unloading_after: false, own_version: 1,
                                  current_version: 1, same_class: true))
      expect(quick.pluck(:own_version)).to eq([2, 2, 2])
      expect(quick.pluck(:at).min).to be >= naps.pluck(:at).max
    end

    it 'never unloads code under a running fiber job when a web request reloads', :aggregate_failures do
      start_capsule(queues: 'io:10f')
      enqueue_all(Array.new(3) { probe(:nap, 1.2) })
      wait_until { JobLog.of(:probe_started).size == 3 }
      # Due while the request below waits for the lock (which keeps anyone from enqueueing meanwhile), so they start
      # on the reactor while the naps are still running.
      2.times { ReloadProbeJob.set(wait: 0.5).perform_later('quick') }

      ReloadProbe.write(2)
      reloaded_at = web_request_reload(timeout: 10)
      wait_until(timeout: 10) { JobLog.of(:probe_nap).size == 3 && JobLog.of(:probe_quick).size == 2 }

      naps = JobLog.of(:probe_nap)
      expect(naps).to all(include(loaded_before: true, loaded_after: true, unloading_after: false, own_version: 1,
                                  same_class: true))
      expect(reloaded_at).to be_a(Float)
      expect(reloaded_at.to_f).to be >= naps.pluck(:at).max
      expect(JobLog.of(:probe_quick).pluck(:own_version)).to eq([2, 2])
    end

    # Active Job wraps each job in the reloader as well. The reactor's own check is made to miss the change here, as
    # it does when the change lands between that check and the job's `execute` (eg. during GoodJob's dequeue query), so
    # only that inner wrap could reload.
    it "never reloads from inside a job fiber, through Active Job's own reloader wrap", :aggregate_failures do
      allow(GoodJob::AsyncExecutor::ReloadGate).to receive(:reload_pending?).and_return(false)
      start_capsule(queues: 'io:20f')
      enqueue_all(Array.new(3) { probe(:nap, 0.9) })
      wait_until { JobLog.of(:probe_started).size == 3 }

      ReloadProbe.write(2)
      enqueue_all([probe(:quick)])
      wait_until(timeout: 10) { JobLog.of(:probe_nap).size == 3 && JobLog.of(:probe_quick).size == 1 }

      expect(JobLog.of(:probe_nap)).to all(include(loaded_before: true, loaded_after: true, unloading_after: false,
                                                   current_version: 1, same_class: true))
      expect(JobLog.of(:probe_quick).first[:own_version]).to eq(1)

      allow(GoodJob::AsyncExecutor::ReloadGate).to receive(:reload_pending?).and_call_original
      enqueue_all([probe(:quick)])
      wait_until { JobLog.of(:probe_quick).size == 2 }
      expect(JobLog.of(:probe_quick).last[:own_version]).to eq(2)
    end

    it 'never drains a reactor when nothing changed', :aggregate_failures do
      drains = Concurrent::AtomicFixnum.new
      subscriber = ActiveSupport::Notifications.subscribe('reload_drain.good_job') { drains.increment }
      allow(interlock).to receive(:start_running).and_call_original
      start_capsule(queues: 'io:10f')

      enqueue_all(Array.new(200) { probe(:quick) })
      wait_until(timeout: 20) { JobLog.of(:probe_quick).size == 200 }

      expect(drains.value).to eq(0)
      expect(interlock).to have_received(:start_running).at_least(:once)
    ensure
      ActiveSupport::Notifications.unsubscribe(subscriber)
    end

    # A job that yields is stopped once the drain has taken shutdown_timeout. One that never yields is stopped only by
    # killing its reactor, after shutdown_timeout more, and its spinning also delays noticing the change: the check
    # scans the app's files, and each step waits for the spinning thread to give up Ruby's lock (2-4s here in all).
    #
    # Under :skiplocked a job holds its row claim (locked_by_id) rather than an advisory lock, and the killed fiber's
    # own release of it is cut short, so the executor releases it once the reactor is gone.
    [
      [:spin, 'a job stuck in a loop that yields', 'stops it', 0.5 + 1, :advisory],
      [:spin_hard, 'a job stuck in a loop that never yields', 'replaces its reactor', (2 * 0.5) + 5, :advisory],
      [:spin_hard, 'a job stuck in a loop that never yields', 'replaces its reactor', (2 * 0.5) + 5, :skiplocked],
    ].each do |mode, description, outcome, bound, lock_strategy|
      it "#{outcome} once the drain outlasts shutdown_timeout, for #{description} under #{lock_strategy.inspect}, " \
         'then retries it on the new code', :aggregate_failures do
        start_capsule(queues: 'io:10f', shutdown_timeout: 0.5, lock_strategy:)
        stuck = probe(mode).tap { |job| enqueue_all([job]) }
        wait_until { JobLog.of(:probe_started).any? }
        reactor = Thread.list.find { |thread| thread.alive? && thread.name&.include?('-reactor-0') }

        ReloadProbe.write(2)
        changed_at = now
        enqueue_all([probe(:quick)])
        wait_until(timeout: 15) { JobLog.of(:probe_quick).any? && GoodJob::Job.find(stuck.job_id).finished? }

        interrupted_after = JobLog.of(:probe_spin_ended).first[:at] - changed_at
        report_timing(format('%<mode>s interrupted %<seconds>.2fs after the change', mode:, seconds: interrupted_after))
        expect(interrupted_after).to be < bound
        expect(JobLog.of(:probe_rerun)).to contain_exactly(include(job_id: stuck.job_id, own_version: 2))
        expect(JobLog.of(:probe_quick).pluck(:own_version)).to eq([2])
        expect(GoodJob::Job.find(stuck.job_id).executions.order(:created_at).pluck(:error_event))
          .to eq(['interrupted', nil])
        wait_until { !reactor.alive? } unless mode == :spin
        expect(reactor.alive?).to be(mode == :spin)

        # The pool still serves jobs, and nothing it held keeps the next reload waiting.
        ReloadProbe.write(3)
        expect(web_request_reload(timeout: 5)).not_to be_nil
        enqueue_all([probe(:quick)])
        wait_until { JobLog.of(:probe_quick).size == 2 }
        expect(JobLog.of(:probe_quick).last[:own_version]).to eq(3)
      end
    end

    # The reactor is killed after shutdown_timeout (0.3s). GoodJob's own threads get longer to stop: killed in the
    # middle of `executor.wrap` (likely within 0.3s while the spinning job hogs Ruby's lock), a thread can die holding
    # a share, with or without fiber pools.
    it 'leaves no share of the reload lock behind when shutdown kills a reactor', :aggregate_failures do
      start_capsule(queues: 'io:10f', shutdown_timeout: 0.3)
      enqueue_all([probe(:spin_hard)])
      wait_until { JobLog.of(:probe_started).any? }
      reactor = Thread.list.find { |thread| thread.alive? && thread.name&.include?('-reactor-0') }

      GoodJob.shutdown(timeout: 3)

      expect(reactor).not_to be_alive
      expect(sharers).to be_empty
      ReloadProbe.write(2)
      expect(web_request_reload(timeout: 5)).not_to be_nil
    end
  end
else
  require 'rails_helper'

  RSpec.describe 'Development code reloading under a fiber pool' do
    describe 'with reloading enabled' do
      # Runs this file in its own process, and always reaps it, killing its process group if it hangs.
      def run_reloading_examples(dir, timeout: 180)
        log = File.join(dir, 'output.log')
        pid = Process.spawn({ RELOADABLE_DIR_VARIABLE => dir, 'RAILS_ENV' => 'reloading' },
                            'bundle', 'exec', 'rspec', __FILE__, *ENV.fetch('RELOADING_SPEC_ARGS', '').split,
                            chdir: File.expand_path('../..', __dir__), out: log, err: %i[child out], pgroup: true)
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
        status = nil
        until (status = Process.wait2(pid, Process::WNOHANG)&.last)
          break if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

          sleep 0.1
        end
        [status, File.read(log)]
      ensure
        if pid && status.nil?
          Process.kill('KILL', -pid)
          Process.wait(pid)
        end
      end

      it 'passes every example, in a process booted with config.enable_reloading', :aggregate_failures do
        Dir.mktmpdir('good_job_reloadable') do |dir|
          status, output = run_reloading_examples(dir)
          RSpec.configuration.reporter.message(output) if ENV['REPORT_TIMINGS']

          expect(status).to be_success, output
          expect(output).to match(/\d+ examples, 0 failures/), output
        end
      end
    end

    describe 'with reloading disabled' do
      include GoodJobHelpers

      it 'never touches the reload lock', :aggregate_failures do
        interlock = ActiveSupport::Dependencies.interlock
        allow(interlock).to receive(:start_running).and_call_original
        allow(interlock).to receive(:done_running).and_call_original
        allow(GoodJob::AsyncExecutor::ReloadGate).to receive(:reload_pending?).and_call_original
        start_capsule(queues: 'io:10f')

        enqueue_all(Array.new(20) { SleepJob.new(0.01) })
        wait_until(timeout: 10) { JobLog.of(:sleep).size == 20 }

        expect(Rails.application.config.enable_reloading).to be(false)
        expect(interlock).not_to have_received(:start_running)
        expect(interlock).not_to have_received(:done_running)
        expect(GoodJob::AsyncExecutor::ReloadGate).not_to have_received(:reload_pending?)
      end
    end
  end
end
