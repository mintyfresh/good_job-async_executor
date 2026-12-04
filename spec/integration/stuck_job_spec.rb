# frozen_string_literal: true

require 'rails_helper'

# A job stuck in a CPU loop at shutdown, beside five jobs that are only sleeping, under each lock strategy. The same
# scenario runs on a thread segment and on fiber segments, and the jobs must end the same way: GoodJob kills a thread
# pool's threads, while a fiber pool stops its fibers (the sleeping ones unwind) and then kills the stuck reactor.
#
# Two fiber shapes cover both ways a sleeping job ends: with one job per reactor it is stopped at its sleep and unwinds
# on a live reactor; on one reactor shared with the stuck job, it is killed along with that reactor's thread.
RSpec.describe 'Jobs stuck at shutdown' do
  include GoodJobHelpers

  let(:shutdown_timeout) { 1 }
  let(:fiber_shapes) { %w[io:6x1f io:6f] }

  # A Postgres connection outside every pool in this process, for looking at the server's state.
  def with_observer_connection
    config = ActiveRecord::Base.connection_db_config.configuration_hash
    connection = PG.connect(host: config[:host], port: config[:port], user: config[:username],
                            password: config[:password], dbname: ActiveRecord::Base.connection_db_config.database)
    yield connection
  ensure
    connection&.close
  end

  def observe(sql, *params)
    with_observer_connection { |connection| connection.exec_params(sql, params).getvalue(0, 0).to_i }
  end

  # Advisory locks are cluster-wide in pg_locks; this restricts them to the current database.
  def in_current_database
    'database = (SELECT oid FROM pg_database WHERE datname = current_database())'
  end

  # Session advisory locks on `key` (a single bigint key, as `pg_advisory_lock(key)` takes), or on anything.
  def advisory_locks(key: nil)
    return observe("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND #{in_current_database}") unless key

    observe(<<~SQL.squish, key >> 32, key & 0xFFFFFFFF)
      SELECT count(*) FROM pg_locks
      WHERE locktype = 'advisory' AND #{in_current_database} AND classid = $1 AND objid = $2 AND objsubid = 1
    SQL
  end

  # Whether the session has ended, giving its backend a moment to exit once the client closed it.
  def session_closed?(pid, timeout: 2)
    deadline = now + timeout
    loop do
      return true if observe('SELECT count(*) FROM pg_stat_activity WHERE pid = $1', pid).zero?
      return false if now > deadline

      sleep 0.05
    end
  end

  # What GoodJob recorded for a job, with the interruption's timestamp left out so runs compare.
  def job_state(job_id)
    job = GoodJob::Job.find(job_id)
    executions = job.executions.order(:created_at).map do |execution|
      { performed: execution.performed_at.present?, finished: execution.finished_at.present?,
        error: normalize_error(execution.error), error_event: execution.error_event, }
    end
    { performed: job.performed_at.present?, finished: job.finished_at.present?, error: normalize_error(job.error),
      error_event: job.error_event, executions_count: job.executions_count, claimed: job.locked_by_id.present?,
      executions:, }
  end

  def normalize_error(error)
    error&.sub(/'[^']*'/, "'<performed_at>'")
  end

  # Shuts down and forgets every capsule, job and log entry, and closes any session a killed thread gave back to the
  # pool, so one scenario's leftovers never reach the next.
  def reset_good_job
    GoodJob::Capsule.instances.each { |capsule| capsule.shutdown(timeout: 5) }
    GoodJob.prune
    GoodJob::Capsule.instances.clear
    GoodJob::Job.delete_all
    JobLog.clear
    ActiveRecord::Base.connection_pool.disconnect!
  end

  # Starts the jobs again as a fresh process would.
  #
  # Under :advisory, `GoodJob.restart` does: the killed jobs' advisory locks went with their sessions. Under
  # :skiplocked and :hybrid, a killed job's row stays claimed by its process record (GoodJob's own release rolls back
  # on a killed thread) until that record expires and another process's cleanup releases it. `GoodJob.restart` keeps
  # the process record, so the old capsule is dropped instead, its records are aged past expiry rather than waiting 5
  # minutes, and a new capsule's notifier runs the cleanup as it starts.
  def start_again(queues:, lock_strategy:)
    return GoodJob.restart if lock_strategy == :advisory

    GoodJob.prune
    GoodJob::Capsule.instances.clear
    GoodJob::Process.update_all(updated_at: (GoodJob::Process::EXPIRED_INTERVAL + 1.minute).ago) # rubocop:disable Rails/SkipsModelValidations
    start_capsule(queues:, lock_strategy:, shutdown_timeout:)
  end

  # Runs five sleeping jobs and then the stuck job on `queues`, shuts GoodJob down with the shutdown timeout, starts
  # it again, and returns what happened at each step.
  def run_scenario(queues:, lock_strategy:, key:)
    reset_good_job
    start_capsule(queues:, lock_strategy:, shutdown_timeout:)
    naps, stuck = start_stuck_jobs(key)

    started = now
    GoodJob.shutdown(timeout: shutdown_timeout)
    result = { queues:, elapsed: now - started, **after_shutdown(naps, stuck, key) }
    report_scenario(lock_strategy, result)

    start_again(queues:, lock_strategy:)
    wait_until(timeout: 15) { JobLog.of(:stuck_rerun).any? && JobLog.of(:nap_rerun).size == 5 }
    GoodJob.shutdown(timeout: 5)

    result.merge(stuck_after_rerun: job_state(stuck.job_id), naps_after_rerun: naps.map { |nap| job_state(nap.job_id) })
  end

  def report_scenario(lock_strategy, result)
    report_timing(format('%<strategy>p %<queues>s: shutdown %<elapsed>.2fs, %<result>p',
                         strategy: lock_strategy, **result.slice(:queues, :elapsed),
                         result: result.except(:queues, :elapsed)))
  end

  # Enqueues five sleeping jobs and, once they all sleep, the stuck job, and waits until it spins.
  def start_stuck_jobs(key)
    naps = Array.new(5) { NapJob.new(30) }
    enqueue_all(naps)
    wait_until(timeout: 10) { JobLog.of(:nap).size == 5 }
    stuck = StuckJob.perform_later(key)
    wait_until(timeout: 10) { JobLog.of(:stuck).any? }
    [naps, stuck]
  end

  # The session is checked first: a backend can still hold its advisory locks for a moment after its client closed it.
  def after_shutdown(naps, stuck, key)
    pid = JobLog.of(:stuck).first[:pid]
    session_closed = session_closed?(pid)
    {
      pid:,
      session_closed_after_shutdown: session_closed,
      stuck_after_shutdown: job_state(stuck.job_id),
      naps_after_shutdown: naps.map { |nap| job_state(nap.job_id) },
      own_lock_after_shutdown: advisory_locks(key:),
      job_lock_after_shutdown: GoodJob::Job.find(stuck.job_id).advisory_locked?,
      advisory_locks_after_shutdown: advisory_locks,
    }
  end

  def unclaimed(state)
    state.except(:claimed)
  end

  # The sleeping jobs' states, which are all alike.
  def nap_states(result, key)
    result[key].map { |state| unclaimed(state) }.uniq
  end

  # The session the stuck job locked on is closed, not reset and handed back: nothing it locked survives.
  def expect_session_closed(result)
    expect(result[:own_lock_after_shutdown]).to eq(0)
    expect(result[:job_lock_after_shutdown]).to be(false)
    expect(result[:advisory_locks_after_shutdown]).to eq(0)
    expect(result[:session_closed_after_shutdown]).to be(true)
  end

  def expect_interrupted_then_rerun(result)
    interrupted = { performed: true, finished: false, error: nil, error_event: nil, executions_count: 1,
                    executions: [{ performed: true, finished: false, error: nil, error_event: nil }], }
    interruption = "GoodJob::InterruptedError: Interrupted after starting perform at '<performed_at>'"
    rerun = { performed: true, finished: true, error: nil, error_event: nil, executions_count: 2, claimed: false,
              executions: [{ performed: true, finished: true, error: interruption, error_event: 'interrupted' },
                           { performed: true, finished: true, error: nil, error_event: nil },], }

    expect(unclaimed(result[:stuck_after_shutdown])).to eq(interrupted)
    expect(nap_states(result, :naps_after_shutdown)).to eq([interrupted])
    expect(result[:stuck_after_rerun]).to eq(rerun)
    expect(result[:naps_after_rerun].uniq).to eq([rerun])
  end

  # Ends any stuck loop a failed example left spinning, then lets the next stuck job spin again.
  after :each do
    StuckJob.released = true
    reset_good_job
  ensure
    StuckJob.released = false
  end

  %i[advisory skiplocked hybrid].each do |lock_strategy|
    it "ends a stuck job and sleeping jobs as threads do under #{lock_strategy.inspect}, leaving nothing locked" do
      threads = run_scenario(queues: 'io:6', lock_strategy:, key: 7_100)
      expect_interrupted_then_rerun(threads)

      fiber_shapes.each_with_index do |queues, index|
        fibers = run_scenario(queues:, lock_strategy:, key: 7_101 + index)

        aggregate_failures(queues) do
          # A thread pool is killed once the shutdown timeout passes; stopped fibers get the shutdown timeout again to
          # unwind before a reactor still running is killed. The spinning job starves every other thread of the GVL
          # meanwhile, which costs threads about as much: they take 1.6-2.6s for a 1s timeout, fibers 2.7-4.2s.
          expect(fibers[:elapsed]).to be < (2 * shutdown_timeout) + 3
          expect(fibers[:stuck_after_shutdown]).to eq(threads[:stuck_after_shutdown])
          expect(nap_states(fibers, :naps_after_shutdown)).to eq(nap_states(threads, :naps_after_shutdown))
          expect(fibers[:stuck_after_rerun]).to eq(threads[:stuck_after_rerun])
          expect(fibers[:naps_after_rerun]).to eq(threads[:naps_after_rerun])
          expect_session_closed(fibers)
        end
      end
    end
  end

  context 'with active_record-async_connection_pool', if: defined?(ActiveRecord::AsyncConnectionPool) do
    around :each do |example|
      original = ActiveRecord::Base.connection_db_config
      ActiveRecord::Base.establish_connection(
        original.configuration_hash.merge(raw_pool: true, max_raw_connections: 10,
                                          application_name: 'good_job_async_executor_stuck_raw_pool')
      )
      example.run
    ensure
      # Stops the capsule while the raw pool it runs on is still the one in place.
      GoodJob::Capsule.instances.each { |capsule| capsule.shutdown(timeout: 5) }
      ActiveRecord::Base.establish_connection(original)
    end

    # A killed fiber's adapter `ensure` blocks must not reset its raw connection and return it to the raw pool: the
    # session the job locked on is closed, and its backend is gone.
    %i[skiplocked advisory].each do |lock_strategy|
      it "closes the stuck job's raw connection under #{lock_strategy.inspect}" do
        fiber_shapes.each_with_index do |queues, index|
          result = run_scenario(queues:, lock_strategy:, key: 7_200 + index)

          aggregate_failures(queues) do
            expect_session_closed(result)
            expect_interrupted_then_rerun(result)
          end
        end
      end
    end
  end

  context 'without active_record-async_connection_pool', unless: defined?(ActiveRecord::AsyncConnectionPool) do
    it 'skips the pool gem examples' do
      skip 'active_record-async_connection_pool is not installed (expected beside this checkout)'
    end
  end
end
