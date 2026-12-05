# frozen_string_literal: true

require 'rails_helper'
require 'stringio'

RSpec.describe 'GoodJob with fiber queue groups' do
  include GoodJobHelpers

  # Counts session advisory locks on `key` (a single bigint key) from outside the app's pools.
  def advisory_locks_on(key)
    connection = PG.connect(**ActiveRecord::Base.connection_db_config.configuration_hash
                                .slice(:host, :port, :user, :password, :dbname), user: ActiveRecord::Base.connection_db_config.configuration_hash[:username],
                                                                                 dbname: ActiveRecord::Base.connection_db_config.database)
    connection.exec_params(<<~SQL.squish, [key >> 32, key & 0xFFFFFFFF]).getvalue(0, 0).to_i
      SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = $1 AND objid = $2 AND objsubid = 1
    SQL
  ensure
    connection&.close
  end

  # One of the capsule's private components. Fails with a clear message when GoodJob has renamed it.
  def capsule_internal(capsule, ivar)
    component = capsule.instance_variable_get(ivar)
    return component unless component.nil?

    raise "GoodJob::Capsule no longer has #{ivar} (GoodJob #{GoodJob::VERSION} renamed its internals?); " \
          'update this spec to the new names.'
  end

  # Pays one-time costs before a timed run, so it times running jobs concurrently: I18n loads its translations on
  # first use, and each new Postgres connection spends a few milliseconds of CPU on SCRAM authentication, which
  # serialises on a reactor thread.
  def warm_up(connections:)
    I18n.available_locales
    pool = ActiveRecord::Base.connection_pool
    Array.new(connections) { pool.checkout.tap(&:verify!) }.each { |connection| pool.checkin(connection) }
  end

  describe 'parsing the queue string' do
    let(:configuration) { good_job_configuration(queues:, threads: 4) }
    let(:queues) { 'io:2x5f;cpu:2;default' }
    let(:multi_scheduler) do
      GoodJob::MultiScheduler.from_configuration(configuration, capsule: GoodJob::Capsule.new(configuration:))
    end

    after :each do
      multi_scheduler&.shutdown(timeout: 5)
    end

    it 'gives fiber segments a fiber executor and leaves the others as GoodJob builds them' do
      stats = multi_scheduler.schedulers.map(&:stats)

      expect(stats[0]).to include(queues: 'io', max_threads: 10, reactors: 2, fibers_per_reactor: 5)
      expect(stats[1]).to include(queues: 'cpu', max_threads: 2)
      expect(stats[2]).to include(queues: 'default', max_threads: 4)
      expect(stats[1..]).to all(satisfy { |scheduler_stats| !scheduler_stats.key?(:reactors) })
    end

    context 'with a malformed count' do
      let(:multi_scheduler) { nil }

      it 'raises naming the segment' do
        expect do
          GoodJob::MultiScheduler.from_configuration(good_job_configuration(queues: 'io:5x;cpu:2'))
        end.to raise_error(ArgumentError, /io:5x/)
      end
    end
  end

  # Shapes reach GoodJob's schedulers by position, so any drift must fail loudly rather than run a fiber segment on
  # threads.
  describe 'handing shapes to schedulers' do
    let(:extension) { GoodJob::AsyncExecutor::MultiSchedulerExtension }
    let(:shape) { GoodJob::AsyncExecutor::QueueShape.parse('5f', default_threads: 1) }
    let(:built) { [] }

    after :each do
      built.each { |scheduler| scheduler.shutdown(timeout: 5) }
      # Unregisters them; `prune` takes candidates only since GoodJob 4.24.
      GoodJob::Scheduler.instances.delete_if { |scheduler| built.include?(scheduler) }
    end

    def build_scheduler(queue_name)
      GoodJob::Scheduler.new(GoodJob::JobPerformer.new(queue_name)).tap { |scheduler| built << scheduler }
    end

    it 'gives each scheduler the shape of its own segment' do
      extension.with_pending_shapes([['io', shape], ['cpu', nil]]) do
        build_scheduler('io')
        build_scheduler('cpu')
      end

      expect(built.map(&:fiber_pool?)).to eq([true, false])
    end

    it 'raises when a scheduler is built for another segment than the next' do
      expect { extension.with_pending_shapes([['io', shape], ['cpu', nil]]) { build_scheduler('cpu') } }
        .to raise_error(GoodJob::AsyncExecutor::Error, /queues="cpu" where queues="io" was expected/)
    end

    it 'raises when a segment gets no scheduler' do
      expect { extension.with_pending_shapes([['io', shape], ['cpu', nil]]) { build_scheduler('io') } }
        .to raise_error(GoodJob::AsyncExecutor::Error, /no scheduler for queues=cpu/)
    end

    it 'raises when more schedulers are built than segments' do
      expect { extension.with_pending_shapes([['io', shape]]) { build_scheduler('io') && build_scheduler('cpu') } }
        .to raise_error(GoodJob::AsyncExecutor::Error, /more schedulers than segments/)
    end

    it 'puts an outer call back after a nested one' do
      extension.with_pending_shapes([['io', shape], ['cpu', nil]]) do
        build_scheduler('io')
        extension.with_pending_shapes([['inner', nil]]) { build_scheduler('inner') }
        build_scheduler('cpu')
      end

      expect(built.map(&:fiber_pool?)).to eq([true, false, false])
    end
  end

  it 'logs the fiber shape when a fiber scheduler starts' do
    log = StringIO.new
    GoodJob::LogSubscriber.loggers << ActiveSupport::Logger.new(log)
    GoodJob::LogSubscriber.reset_logger
    configuration = good_job_configuration(queues: 'io:2x5f;cpu:2', lock_strategy: :skiplocked)

    GoodJob::MultiScheduler.from_configuration(configuration, capsule: GoodJob::Capsule.new(configuration:))
      .shutdown(timeout: 5)

    expect(log.string).to include('started scheduler with queues=io max_fibers=10 reactors=2.')
    expect(log.string).to include('started scheduler with queues=cpu max_threads=2.')
  ensure
    GoodJob::LogSubscriber.loggers.pop
    GoodJob::LogSubscriber.reset_logger
  end

  describe 'running jobs' do
    it 'runs 200 sleeping jobs on 200 fibers at once' do
      warm_up(connections: 210)
      enqueue_all(Array.new(200) { SleepJob.new(0.5) })
      started = now
      start_capsule(queues: 'io:200f;cpu:2', lock_strategy: :skiplocked)

      wait_until(timeout: 10) { JobLog.of(:sleep).size == 200 }

      # 100s in series. The margin is for slow CI runners (boot, polling, connection setup), not for concurrency.
      expect(now - started).to be < 5
      expect(JobLog.of(:sleep).pluck(:thread)).to all(include('-reactor-'))
    end

    it 'runs thread segment jobs on GoodJob threads, not reactors' do
      enqueue_all(Array.new(5) { CpuJob.new })
      start_capsule(queues: 'io:200f;cpu:2', lock_strategy: :skiplocked)

      wait_until { JobLog.of(:cpu).size == 5 }

      threads = JobLog.of(:cpu).pluck(:thread)
      expect(threads).to all(include('queues=cpu max_threads=2'))
      expect(threads).not_to include(a_string_including('-reactor-'))
    end
  end

  describe 'guards' do
    it 'refuses a fiber count in GOOD_JOB_THREADS' do
      configuration = GoodJob::Configuration.new({}, env: { 'GOOD_JOB_THREADS' => '100f' })

      expect { configuration.threads }.to raise_error(ArgumentError, /GOOD_JOB_THREADS/)
      expect { configuration.max_threads }.to raise_error(ArgumentError, /GOOD_JOB_THREADS/)
      expect { GoodJob::MultiScheduler.from_configuration(configuration) }
        .to raise_error(ArgumentError, /GOOD_JOB_THREADS/)
    end

    it 'refuses a fiber count in the threads option' do
      configuration = GoodJob::Configuration.new({ max_threads: '5x10F' })

      expect { configuration.max_threads }.to raise_error(ArgumentError, /max_threads/)
    end

    it 'raises IsolationError for a fiber segment under thread isolation' do
      ActiveRecord::Base.connection_handler.clear_active_connections!
      ActiveSupport::IsolatedExecutionState.isolation_level = :thread
      configuration = good_job_configuration(queues: 'io:5f')

      expect { GoodJob::MultiScheduler.from_configuration(configuration, capsule: GoodJob::Capsule.new(configuration:)) }
        .to raise_error(GoodJob::AsyncExecutor::IsolationError, /isolation_level = :fiber/)
    ensure
      ActiveSupport::IsolatedExecutionState.isolation_level = :fiber
    end

    it 'refuses an invalid GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT when a fiber pool is built' do
      variable = GoodJob::AsyncExecutor::HARD_STOP_TIMEOUT_VARIABLE
      saved = ENV.fetch(variable, nil)
      ENV[variable] = 'soon'
      ActiveRecord::Base.connection_handler.clear_active_connections!
      configuration = good_job_configuration(queues: 'io:5f')

      expect { GoodJob::MultiScheduler.from_configuration(configuration, capsule: GoodJob::Capsule.new(configuration:)) }
        .to raise_error(ArgumentError, /#{variable}.*"soon"/)
    ensure
      saved.nil? ? ENV.delete(variable) : ENV.store(variable, saved)
    end

    it 'does not check isolation for thread segments' do
      ActiveRecord::Base.connection_handler.clear_active_connections!
      ActiveSupport::IsolatedExecutionState.isolation_level = :thread
      configuration = good_job_configuration(queues: 'cpu:2')

      multi_scheduler = GoodJob::MultiScheduler.from_configuration(configuration,
                                                                   capsule: GoodJob::Capsule.new(configuration:))
      expect(multi_scheduler.schedulers.size).to eq(1)
      multi_scheduler.shutdown(timeout: 5)
    ensure
      ActiveSupport::IsolatedExecutionState.isolation_level = :fiber
    end

    it 'warns once per fiber scheduler under the advisory lock strategy' do
      log = StringIO.new
      saved_logger = GoodJob.logger
      GoodJob.logger = ActiveSupport::Logger.new(log)
      configuration = good_job_configuration(queues: 'io:5f;cpu:2', lock_strategy: :advisory)

      multi_scheduler = GoodJob::MultiScheduler.from_configuration(configuration,
                                                                   capsule: GoodJob::Capsule.new(configuration:))
      multi_scheduler.restart
      multi_scheduler.shutdown(timeout: 5)

      expect(log.string.scan('skiplocked').size).to eq(1)
      expect(log.string).to include('queues=io max_fibers=5 reactors=1')
    ensure
      GoodJob.logger = saved_logger
    end

    it 'does not warn under the skiplocked lock strategy' do
      log = StringIO.new
      saved_logger = GoodJob.logger
      GoodJob.logger = ActiveSupport::Logger.new(log)
      configuration = good_job_configuration(queues: 'io:5f', lock_strategy: :skiplocked)

      GoodJob::MultiScheduler.from_configuration(configuration, capsule: GoodJob::Capsule.new(configuration:))
        .shutdown(timeout: 5)

      expect(log.string).not_to include('skiplocked')
    ensure
      GoodJob.logger = saved_logger
    end
  end

  describe 'the kill grace' do
    # The global configuration says 30s; the capsule's own says 0.3s, and that is the one its schedulers use.
    it "comes from the capsule's own shutdown_timeout, not the global one" do
      good_job_configuration(shutdown_timeout: 30)
      capsule = GoodJob::Capsule.new(
        configuration: GoodJob::Configuration.new({ execution_mode: :async, enable_cron: false, poll_interval: 1,
                                                    queues: 'io:5f', shutdown_timeout: 0.3,
                                                    lock_strategy: :skiplocked, })
      )
      capsule.start
      StuckJob.perform_later(4243)
      wait_until { JobLog.of(:stuck).any? }

      started = now
      capsule.shutdown(timeout: 0)

      expect(now - started).to be < 2
    end
  end

  # A forking server (Puma's preload_app! in cluster mode) forks after GoodJob started. GoodJob's own notifier does not
  # survive a fork (apps shut GoodJob down before forking), but a fiber scheduler must not be what hangs a restart.
  describe 'in a forked child' do
    # The child enqueues in-process, as a forked web worker would, so GoodJob's own `create_thread` posts the job. So
    # that the parent cannot take the job first, its poller (which polls once on start) and notifier are stopped, and
    # its schedulers left idle but running, before the fork.
    it 'runs a job enqueued there on a fiber pool without any restart' do
      capsule = start_capsule(queues: 'default:2;io:5f', lock_strategy: :skiplocked)
      %i[@poller @notifier].each { |component| capsule_internal(capsule, component).shutdown(timeout: 5) }
      schedulers = capsule_internal(capsule, :@multi_scheduler).schedulers
      wait_until { schedulers.all? { |scheduler| scheduler.stats[:active_threads].zero? } }
      reader, writer = IO.pipe
      pid = fork do
        reader.close
        io_scheduler = capsule_internal(capsule, :@multi_scheduler).schedulers.find(&:fiber_pool?)
        GoodJob::Adapter.new(execution_mode: :async_all, _capsule: capsule).enqueue(SleepJob.new(0))
        wait_until(timeout: 10) { JobLog.of(:sleep).any? }
        result = { thread: JobLog.of(:sleep).first[:thread] }
        io_scheduler.shutdown(timeout: 5)
        writer.write(Marshal.dump(result.merge(shutdown: io_scheduler.shutdown?)))
      rescue Exception => error # rubocop:disable Lint/RescueException
        writer.write(Marshal.dump(error: "#{error.class}: #{error.message}"))
      ensure
        writer.close
        exit!(0)
      end
      writer.close
      raise 'child hung' unless reader.wait_readable(20)

      result = Marshal.load(reader.read) # rubocop:disable Security/MarshalLoad
      expect(result).to match(thread: include('-reactor-'), shutdown: true)
    ensure
      if pid
        Process.kill('KILL', pid) unless Process.wait(pid, Process::WNOHANG)
        Process.wait(pid) rescue nil # rubocop:disable Style/RescueModifier
      end
      reader&.close
    end

    it 'restarts a fiber scheduler without hanging, which then takes work' do
      configuration = good_job_configuration(queues: 'io:5f', lock_strategy: :skiplocked)
      scheduler = GoodJob::MultiScheduler.from_configuration(configuration,
                                                             capsule: GoodJob::Capsule.new(configuration:))
        .schedulers.first
      reader, writer = IO.pipe
      pid = fork do
        reader.close
        started = now
        scheduler.restart
        result = { restarted_after: now - started, running: scheduler.running?,
                   ready: scheduler.stats[:available_threads], }
        scheduler.shutdown(timeout: -1)
        writer.write(Marshal.dump(result.merge(shutdown: scheduler.shutdown?)))
      rescue Exception => error # rubocop:disable Lint/RescueException
        writer.write(Marshal.dump(error: "#{error.class}: #{error.message}"))
      ensure
        writer.close
        exit!(0)
      end
      writer.close
      raise 'child hung' unless reader.wait_readable(20)

      result = Marshal.load(reader.read) # rubocop:disable Security/MarshalLoad
      expect(result).to match(restarted_after: be < 2, running: true, ready: be_positive, shutdown: true)
    ensure
      if pid
        Process.kill('KILL', pid) unless Process.wait(pid, Process::WNOHANG)
        Process.wait(pid) rescue nil # rubocop:disable Style/RescueModifier
      end
      reader&.close
      scheduler&.shutdown(timeout: 5)
    end
  end

  describe 'restarting after a kill escalation' do
    it 'runs new jobs and leaves no lock held by the killed job' do
      start_capsule(queues: 'io:20f', shutdown_timeout: 0.5, lock_strategy: :advisory)
      stuck = StuckJob.perform_later(4242)
      wait_until { JobLog.of(:stuck).any? }
      expect(advisory_locks_on(4242)).to eq(1)

      started = now
      GoodJob.shutdown(timeout: 0.5)
      expect(now - started).to be < 3
      GoodJob.restart

      SleepJob.perform_later(0)
      wait_until { JobLog.of(:sleep).any? && JobLog.of(:stuck_rerun).any? }

      expect(advisory_locks_on(4242)).to eq(0)
      expect(GoodJob::Job.find(stuck.provider_job_id || stuck.job_id)).not_to be_advisory_locked
      killed_fiber = JobLog.of(:stuck).first[:fiber]
      owners = ActiveRecord::Base.connection_handler.connection_pool_list.flat_map(&:connections).map(&:owner)
      expect(owners).not_to include(killed_fiber)
    end
  end
end
