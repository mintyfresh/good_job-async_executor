# frozen_string_literal: true

require 'rails_helper'

# A second database connection with the pool gem's raw pool on, leaving the rest of the suite on stock ActiveRecord.
class RawPoolRecord < ApplicationRecord
  self.abstract_class = true
end

RSpec.describe GoodJob::AsyncExecutor::ConnectionCleanup do
  self.use_transactional_tests = false

  let(:lock_key) { 42 }

  # Counts session advisory locks on `lock_key` from a connection outside every pool.
  def advisory_locks
    config = ActiveRecord::Base.connection_db_config.configuration_hash
    connection = PG.connect(host: config[:host], port: config[:port], user: config[:username],
                            password: config[:password], dbname: ActiveRecord::Base.connection_db_config.database)
    connection.exec("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = #{lock_key}")
      .getvalue(0, 0).to_i
  ensure
    connection&.close
  end

  # A suspended fiber that leased a connection from `model`'s pool and holds a session advisory lock on it.
  def locking_fiber(model)
    fiber = Fiber.new do
      model.lease_connection.select_value("SELECT pg_advisory_lock(#{lock_key})")
      Fiber.yield
    end
    fiber.resume
    fiber
  end

  def leased_by(pool, fiber)
    pool.connections.select { |connection| connection.owner.equal?(fiber) }
  end

  shared_examples 'releasing what a fiber holds' do
    it 'closes the session, so its advisory lock is released, and drops the lease' do
      fiber = locking_fiber(model)
      expect(advisory_locks).to eq(1)
      expect(leased_by(pool, fiber).size).to eq(1)

      described_class.release([fiber])

      expect(advisory_locks).to eq(0)
      expect(leased_by(pool, fiber)).to be_empty
      expect(pool.instance_variable_get(:@leases)[fiber].connection).to be_nil
    end

    it 'leaves other fibers connections alone' do
      fiber = locking_fiber(model)
      other = Fiber.new do
        model.lease_connection.select_value('SELECT 1')
        Fiber.yield
      end
      other.resume

      described_class.release([fiber])

      expect(leased_by(pool, other).size).to eq(1)
      expect(leased_by(pool, other).first).to be_active
    ensure
      described_class.release([other]) if other
    end

    it 'does nothing for fibers that are dead or hold no connection' do
      dead = Fiber.new { model.lease_connection.select_value('SELECT 1') }
      dead.resume
      idle = Fiber.new { Fiber.yield }
      idle.resume

      expect { described_class.release([dead, idle]) }.not_to raise_error
      expect { described_class.release([]) }.not_to raise_error
    end
  end

  # Leases a connection, locks on it, and parks in a block that checks the connection back in on the way out, as
  # Rails' executor does, on a thread that is then killed. Returns the adapter it used.
  def kill_thread_holding_connection(reactor:)
    leased = Thread::Queue.new
    thread = Thread.new do
      Thread.current.thread_variable_set(GoodJob::AsyncExecutor::Reactor::THREAD_VARIABLE, true) if reactor
      ActiveRecord::Base.connection_pool.with_connection do |connection|
        connection.execute("SELECT pg_advisory_lock(#{lock_key})")
        leased << connection
        sleep
      end
    end
    adapter = leased.pop
    thread.kill
    thread.join
    adapter
  end

  describe 'a connection checked in while a thread is killed' do
    let(:pool) { ActiveRecord::Base.connection_pool }

    it 'is closed and removed when the thread is a reactor' do
      adapter = kill_thread_holding_connection(reactor: true)

      expect(advisory_locks).to eq(0)
      expect(pool.connections).not_to include(adapter)
    end

    it 'goes back to the pool as usual on any other thread' do
      adapter = kill_thread_holding_connection(reactor: false)

      expect(pool.connections).to include(adapter)
      expect(adapter.owner).to be_nil
    ensure
      pool.remove(adapter)
      adapter.disconnect!
    end
  end

  context 'with stock ActiveRecord' do
    let(:model) { ActiveRecord::Base }
    let(:pool) { ActiveRecord::Base.connection_pool }

    it_behaves_like 'releasing what a fiber holds'

    it 'disconnects and removes the adapter' do
      fiber = locking_fiber(model)
      adapter = leased_by(pool, fiber).first

      described_class.release([fiber])

      expect(adapter).not_to be_active
      expect(pool.connections).not_to include(adapter)
    end

    # The reactor thread got 0.5s to die and did not, so it may still be inside the adapter. Release must neither wait
    # for it nor fail; closing the connection under it is what unsticks it.
    it 'closes the connection without waiting while another thread holds the adapter lock' do
      fiber = locking_fiber(model)
      adapter = leased_by(pool, fiber).first
      adapter.lock_thread = Fiber.current
      holding = Thread::Queue.new
      finish = Thread::Queue.new
      holder = Thread.new do
        adapter.lock.synchronize do
          holding << true
          finish.pop
        end
      end
      holding.pop

      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      described_class.release([fiber])

      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).to be < 1
      expect(advisory_locks).to eq(0)
      expect(pool.connections).not_to include(adapter)
    ensure
      finish&.push(true)
      holder&.join
    end
  end

  context 'with active_record-async_connection_pool', if: defined?(ActiveRecord::AsyncConnectionPool) do
    let(:model) { RawPoolRecord }
    let(:pool) { RawPoolRecord.connection_pool }

    before :each do
      RawPoolRecord.establish_connection(
        ActiveRecord::Base.connection_db_config.configuration_hash.merge(raw_pool: true, max_raw_connections: 2)
      )
    end

    after :each do
      RawPoolRecord.remove_connection
    end

    it_behaves_like 'releasing what a fiber holds'

    it 'drops the raw connection, freeing its slot' do
      fiber = locking_fiber(model)
      expect(pool.raw_pool.stat).to include(busy: 1)

      described_class.release([fiber])

      expect(pool.raw_pool.stat).to include(busy: 0)
    end
  end

  context 'without active_record-async_connection_pool', unless: defined?(ActiveRecord::AsyncConnectionPool) do
    it 'skips the pool gem examples' do
      skip 'active_record-async_connection_pool is not installed (expected beside this checkout)'
    end
  end
end
