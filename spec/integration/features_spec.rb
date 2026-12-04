# frozen_string_literal: true

require 'rails_helper'

RSpec.describe 'GoodJob features under a fiber pool' do
  include GoodJobHelpers

  let(:queues) { 'io:50f' }

  # A Postgres connection outside every pool in this process, for looking at the server's state.
  def with_observer_connection
    config = ActiveRecord::Base.connection_db_config.configuration_hash
    connection = PG.connect(host: config[:host], port: config[:port], user: config[:username],
                            password: config[:password], dbname: ActiveRecord::Base.connection_db_config.database)
    yield connection
  ensure
    connection&.close
  end

  def advisory_lock_count
    with_observer_connection do |connection|
      connection.exec("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'").getvalue(0, 0).to_i
    end
  end

  def on_reactor?(entries)
    entries.pluck(:thread).all? { |name| name.to_s.include?('-reactor-') }
  end

  it 'runs a cron entry' do
    start_capsule(queues:, lock_strategy: :skiplocked, enable_cron: true,
                  cron: { fiber_probe: { cron: '* * * * * *', class: 'CronProbeJob' } })

    wait_until(timeout: 5) { JobLog.of(:cron).any? }

    expect(on_reactor?(JobLog.of(:cron))).to be(true)
    expect(GoodJob::Job.where(cron_key: 'fiber_probe')).to exist
  end

  it 'keeps jobs limited by perform_limit: 1 from overlapping' do
    start_capsule(queues:, lock_strategy: :skiplocked)
    enqueue_all([LimitedJob.new(0.5), LimitedJob.new(0.5)])

    # The one turned away retries after ActiveJob's polynomial backoff, about 3s.
    wait_until(timeout: 15) { JobLog.of(:limited).size == 2 }

    first, second = JobLog.of(:limited).sort_by { |entry| entry[:started] }
    expect(second[:started]).to be >= first[:finished]
    expect(on_reactor?(JobLog.of(:limited))).to be(true)
    expect(GoodJob::Execution.where(error_event: 'retried')).to exist
  end

  it "fires a batch's callback" do
    start_capsule(queues:, lock_strategy: :skiplocked)

    batch = GoodJob::Batch.enqueue(on_finish: BatchCallbackJob) do
      Array.new(3) { SleepJob.perform_later(0.1) }
    end
    wait_until(timeout: 10) { JobLog.of(:batch_callback).any? }

    expect(JobLog.of(:sleep).size).to eq(3)
    expect(JobLog.of(:batch_callback).pluck(:event)).to eq([:finish])
    expect(on_reactor?(JobLog.of(:batch_callback))).to be(true)
    expect(batch.reload).to be_finished
  end

  it 'retries a raising job and records its error' do
    start_capsule(queues:, lock_strategy: :skiplocked)
    job = FlakyJob.perform_later

    wait_until(timeout: 10) { GoodJob::Job.find(job.job_id).finished? }

    record = GoodJob::Job.find(job.job_id)
    expect(JobLog.of(:flaky).pluck(:attempt)).to eq([1, 2])
    expect(on_reactor?(JobLog.of(:flaky))).to be(true)
    expect(record.executions.order(:created_at).pluck(:error)).to eq(['RuntimeError: flaky failure', nil])
    expect(record.executions.order(:created_at).first.error_event).to eq('retried')
    expect(record).to be_succeeded
  end

  it 'starts a newly enqueued job on NOTIFY, without polling' do
    start_capsule(queues:, lock_strategy: :skiplocked, poll_interval: 30, enable_listen_notify: true)
    notifiers = GoodJob::Notifier.instances.select(&:running?)
    schedulers = GoodJob::Scheduler.instances.select(&:running?)
    wait_until { notifiers.any? && notifiers.all?(&:listening?) }
    # Polling would only find the job 30s after the capsule started, and the scheduler's startup work is done.
    wait_until { schedulers.any? && schedulers.all? { |scheduler| scheduler.stats[:active_threads].zero? } }

    started = now
    SleepJob.perform_later(0)
    wait_until(timeout: 5) { JobLog.of(:sleep).any? }
    elapsed = now - started
    report_timing(format('NOTIFY pickup: %<elapsed>.3fs', elapsed:))

    expect(elapsed).to be < 0.5
    expect(on_reactor?(JobLog.of(:sleep))).to be(true)
  end

  it "keeps each job's Current attributes and GoodJob current job to itself on one reactor" do
    start_capsule(queues:, lock_strategy: :skiplocked)
    jobs = [StateJob.new('first', 2), StateJob.new('second', 2)]
    enqueue_all(jobs)

    wait_until(timeout: 10) { JobLog.of(:state).size == 2 }

    entries = JobLog.of(:state)
    expect(entries.pluck(:overlapped)).to all(be(true))
    expect(entries.pluck(:thread).uniq.size).to eq(1)
    expect(on_reactor?(entries)).to be(true)
    entries.each do |entry|
      expect(entry[:before]).to eq([entry[:marker], entry[:job_id]])
      expect(entry[:after]).to eq([entry[:marker], entry[:job_id]])
    end
    expect(entries.pluck(:job_id)).to match_array(jobs.map(&:job_id))
  end

  describe 'lock strategies' do
    %i[advisory skiplocked hybrid].each do |strategy|
      it "runs 100 sleep jobs to completion under #{strategy.inspect} and leaves no lock behind" do
        start_capsule(queues:, lock_strategy: strategy)
        enqueue_all(Array.new(100) { SleepJob.new(0.05) })

        wait_until(timeout: 15) { GoodJob::Job.finished.count == 100 }

        expect(JobLog.of(:sleep).size).to eq(100)
        expect(on_reactor?(JobLog.of(:sleep))).to be(true)
        wait_until(timeout: 2) { advisory_lock_count.zero? }
        expect(GoodJob::Job.where.not(locked_by_id: nil)).not_to exist
      end
    end
  end

  context 'with active_record-async_connection_pool', if: defined?(ActiveRecord::AsyncConnectionPool) do
    let(:application_name) { 'good_job_async_executor_raw_pool' }

    around :each do |example|
      original = ActiveRecord::Base.connection_db_config
      ActiveRecord::Base.establish_connection(
        original.configuration_hash.merge(raw_pool: true, max_raw_connections: 3, application_name:)
      )
      example.run
    ensure
      # Stops the capsule while the raw pool it runs on is still the one in place.
      GoodJob::Capsule.instances.each { |capsule| capsule.shutdown(timeout: 5) }
      ActiveRecord::Base.establish_connection(original)
    end

    # This process's connections: the app's, and the notifier's, which GoodJob names itself.
    def app_connection_count(connection)
      connection.exec_params(<<~SQL.squish, [application_name]).getvalue(0, 0).to_i
        SELECT count(*) FROM pg_stat_activity WHERE application_name IN ($1, 'GoodJob::Notifier')
      SQL
    end

    it 'runs 300 jobs on at most 3 connections plus the notifier' do
      counts = Concurrent::Array.new
      sampling = Concurrent::AtomicBoolean.new(true)
      sampler = Thread.new do
        with_observer_connection do |connection|
          while sampling.true?
            counts << app_connection_count(connection)
            sleep 0.01
          end
        end
      end

      started = now
      start_capsule(queues: 'io:300f', lock_strategy: :skiplocked)
      enqueue_all(Array.new(300) { QueryJob.new(0.3) })
      wait_until(timeout: 30) { JobLog.of(:query).size == 300 }
      elapsed = now - started
      sampling.make_false
      sampler.join
      report_timing(format('raw pool: 300 jobs in %<elapsed>.2fs, peak %<peak>d connections over %<samples>d samples',
                           elapsed:, peak: counts.max, samples: counts.size))

      expect(counts.max).to be <= 4
      expect(counts.max).to be_positive
      expect(on_reactor?(JobLog.of(:query))).to be(true)
    ensure
      sampling&.make_false
      sampler&.join
    end
  end

  context 'without active_record-async_connection_pool', unless: defined?(ActiveRecord::AsyncConnectionPool) do
    it 'skips the pool gem example' do
      skip 'active_record-async_connection_pool is not installed (expected beside this checkout)'
    end
  end
end
