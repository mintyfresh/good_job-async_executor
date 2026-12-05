# frozen_string_literal: true

require 'timeout'
require 'concurrent'
require 'good_job/async_executor/executor'

RSpec.describe GoodJob::AsyncExecutor::Executor do
  subject(:executor) { described_class.new(shape:, name: 'test-pool') }

  let(:shape) { GoodJob::AsyncExecutor::QueueShape.parse(shape_string, default_threads: 1) }
  let(:shape_string) { '2x3f' }

  # Gates that blocked tasks wait on; opened in `after` so no reactor is left with a stuck fiber.
  let(:gates) { [] }

  after :each do
    gates.each(&:close)
    executor.shutdown
    raise 'Executor did not terminate' unless executor.wait_for_termination(5)
  end

  # Polls until the block is truthy, failing after the timeout.
  def wait_until(timeout: 2)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield
      raise 'Timed out waiting for condition' if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.005
    end
  end

  # Posts a task that blocks until its gate is closed, recording that it started.
  def post_blocker(started)
    gate = Thread::Queue.new
    gates << gate
    executor.post do
      started << Thread.current
      gate.pop
    end
  end

  # Tracks in-flight tasks per reactor thread and the most seen at once.
  def track_concurrency(in_flight, peak, lock)
    lock.synchronize do
      in_flight[Thread.current] += 1
      peak[Thread.current] = [peak[Thread.current], in_flight[Thread.current]].max
    end
    yield
  ensure
    lock.synchronize { in_flight[Thread.current] -= 1 }
  end

  describe 'slot counting' do
    it 'reports every slot free when idle' do
      expect(executor.ready_worker_count).to eq(6)
    end

    it 'runs a 7th task only once a slot frees', :aggregate_failures do
      started = Thread::Queue.new
      6.times { post_blocker(started) }
      wait_until { started.size == 6 }
      expect(executor.ready_worker_count).to eq(0)

      seventh = Concurrent::Event.new
      expect(executor.post { seventh.set }).to be(true)
      expect(seventh.wait(0.1)).to be(false)
      expect(executor.ready_worker_count).to eq(0)

      gates.each(&:close)
      expect(seventh.wait(1)).to be(true)
      wait_until { executor.ready_worker_count == 6 }
    end

    it 'passes post arguments to the task' do
      result = Concurrent::IVar.new
      executor.post(1, 2) { |a, b| result.set(a + b) }

      expect(result.value(1)).to eq(3)
    end

    it 'raises without a block' do
      expect { executor.post }.to raise_error(ArgumentError)
    end
  end

  describe 'real concurrency' do
    let(:shape_string) { '50f' }

    it 'runs 50 sleeping tasks at once', :aggregate_failures do
      latch = Concurrent::CountDownLatch.new(50)
      started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      50.times do
        executor.post do
          sleep 0.2
          latch.count_down
        end
      end

      # 10s in series. The margin is for slow CI runners, not for concurrency.
      expect(latch.wait(5)).to be(true)
      expect(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at).to be < 3
    end
  end

  describe 'spreading across reactors' do
    let(:shape_string) { '5x10f' }

    it 'runs 50 sleeping tasks on exactly 5 reactor threads', :aggregate_failures do
      threads = Concurrent::Set.new
      latch = Concurrent::CountDownLatch.new(50)
      50.times do
        executor.post do
          threads << Thread.current
          sleep 0.1
          latch.count_down
        end
      end

      expect(latch.wait(2)).to be(true)
      expect(threads.size).to eq(5)
      expect(threads.map(&:name)).to match_array((0...5).map { |i| "test-pool-reactor-#{i}" })
    end
  end

  describe 'concurrent-ruby wrappers' do
    it 'runs a Future' do
      expect(Concurrent::Future.new(executor:) { 42 }.execute.value(1)).to eq(42)
    end

    it 'runs a ScheduledTask once', :aggregate_failures do
      runs = Concurrent::AtomicFixnum.new
      task = Concurrent::ScheduledTask.new(0.05, executor:) { runs.increment }.execute

      expect(task.value(1)).to eq(1)
      sleep 0.1
      expect(runs.value).to eq(1)
    end
  end

  describe 'errors' do
    subject(:executor) { described_class.new(shape:, name: 'test-pool', on_error: -> (error) { errors << error }) }

    let(:errors) { Thread::Queue.new }
    let(:fatal_error) { Class.new(Exception) } # rubocop:disable Lint/InheritException

    it 'frees the slot of a task that raises a StandardError or an Exception, reports both, and keeps serving',
       :aggregate_failures do
      error_class = fatal_error
      executor.post { raise 'boom' }
      executor.post { raise error_class, 'fatal boom' }
      wait_until { executor.ready_worker_count == 6 && errors.size == 2 }

      expect(Array.new(2) { errors.pop.message }).to contain_exactly('boom', 'fatal boom')
      expect(Concurrent::Future.new(executor:) { :still_serving }.execute.value(1)).to eq(:still_serving)
    end

    it 'keeps serving after many fatal errors on a single slot', :aggregate_failures do
      error_class = fatal_error
      single = described_class.new(shape: GoodJob::AsyncExecutor::QueueShape.parse('1f', default_threads: 1),
                                   name: 'single', on_error: -> (error) { errors << error })
      # Two at a time, the cap for one slot, so the queued task starts right after the first one's fatal error.
      10.times do
        2.times { expect(single.post { raise error_class }).to be(true) }
        wait_until { single.ready_worker_count == 1 }
      end

      expect(Concurrent::Future.new(executor: single) { :ok }.execute.value(1)).to eq(:ok)
      expect(errors.size).to eq(20)
      expect(single.ready_worker_count).to eq(1)
    ensure
      single&.shutdown
      single&.wait_for_termination(1)
    end

    it 'leaves a Future rejected when its task raises a StandardError', :aggregate_failures do
      future = Concurrent::Future.new(executor:) { raise ArgumentError, 'bad' }.execute

      expect(future.wait(1)).to be_rejected
      expect(future.reason).to be_a(ArgumentError)
      wait_until { executor.ready_worker_count == 6 }
    end
  end

  describe 'a task stopped with Async::Stop' do
    it 'frees its slot and the reactor keeps serving', :aggregate_failures do
      executor.post { raise Async::Stop }
      wait_until { executor.ready_worker_count == 6 }

      expect(Concurrent::Future.new(executor:) { :ok }.execute.value(1)).to eq(:ok)
    end
  end

  describe 'an error handler that raises a non-StandardError' do
    subject(:executor) do
      described_class.new(shape:, name: 'test-pool', on_error: -> (_error) { raise handler_error, 'handler boom' })
    end

    let(:shape_string) { '1x1f' }
    let(:handler_error) { Class.new(Exception) } # rubocop:disable Lint/InheritException

    it 'is warned about and does not take the reactor down', :aggregate_failures do
      expect do
        executor.post { raise 'boom' }
        wait_until { executor.ready_worker_count == 1 }
      end.to output(/error handler raised .*handler boom/).to_stderr

      expect(Concurrent::Future.new(executor:) { :ok }.execute.value(1)).to eq(:ok)
      expect(executor).to be_running
    end
  end

  describe 'a reactor that dies' do
    subject(:executor) { described_class.new(shape:, name: 'test-pool', on_error: -> (error) { errors << error }) }

    let(:errors) { Thread::Queue.new }
    let(:fatal_error) { Class.new(Exception) } # rubocop:disable Lint/InheritException

    # Kills a reactor thread from outside with an exception, as a bug in the reactor itself would.
    def crash_reactor(index)
      executor
      thread = nil
      wait_until { thread = Thread.list.find { |t| t.name == "test-pool-reactor-#{index}" } }
      thread.raise(fatal_error, 'reactor crashed')
      wait_until { !thread.alive? }
    end

    # A reactor's loop can die (eg. a FiberError at very high fiber counts). For `Mf` that would stop the segment for
    # good, so a fresh reactor takes its place at once.
    context 'with other reactors alive' do
      let(:shape_string) { '2x1f' }

      it 'reports the error, replaces the reactor, and keeps serving on every reactor', :aggregate_failures do
        crash_reactor(0)

        expect(errors.pop(timeout: 1).message).to eq('reactor crashed')
        expect(errors.pop(timeout: 1)).to be_a(GoodJob::AsyncExecutor::Error)
          .and(have_attributes(message: 'test-pool-reactor-0 exited unexpectedly and was replaced'))
        expect(executor).to have_attributes(running?: true, ready_worker_count: 2)
        started = Thread::Queue.new
        2.times { post_blocker(started) }
        wait_until { started.size == 2 }
        expect(Array.new(2) { started.pop.name }).to contain_exactly('test-pool-reactor-0', 'test-pool-reactor-1')
      end
    end

    context 'with no reactors alive' do
      let(:shape_string) { '1x1f' }

      it 'replaces the reactor, so the pool keeps running', :aggregate_failures do
        crash_reactor(0)
        wait_until { errors.size == 2 }

        expect(executor).to have_attributes(running?: true, shuttingdown?: false, shutdown?: false)
        expect(Concurrent::Future.new(executor:) { Thread.current.name }.execute.value(1)).to eq('test-pool-reactor-0')
      end
    end

    context 'when shutting down' do
      let(:shape_string) { '1x1f' }

      it 'does not replace it', :aggregate_failures do
        gate = Thread::Queue.new
        gates << gate
        executor.post { gate.pop }
        wait_until { executor.running_fibers.size == 1 }
        executor.shutdown
        crash_reactor(0)

        expect(errors.pop(timeout: 1).message).to eq('reactor crashed')
        expect(errors.pop(timeout: 0.2)).to be_nil
        expect(executor).to have_attributes(running?: false, shutdown?: true)
      end
    end
  end

  describe 'a full pool' do
    let(:shape_string) { '1x2f' }

    it 'queues up to one task per slot, then discards', :aggregate_failures do
      started = Thread::Queue.new
      4.times { expect(post_blocker(started)).to be(true) }
      wait_until { started.size == 2 }

      discarded = Concurrent::AtomicBoolean.new
      expect(executor.post { discarded.make_true }).to be(false)

      gates.each(&:close)
      wait_until { started.size == 4 && executor.ready_worker_count == 2 }
      expect(discarded).to be_false
    end

    it 'can overflow' do
      expect(executor.can_overflow?).to be(true)
    end
  end

  describe 'default error reporting' do
    it 'reports escaping errors to GoodJob.on_thread_error, or to stderr without GoodJob', :aggregate_failures do
      report = lambda do
        executor.post { raise 'escaped' }
        wait_until { executor.ready_worker_count == 6 }
      end

      if GoodJob.respond_to?(:_on_thread_error)
        allow(GoodJob).to receive(:_on_thread_error)
        report.call
        expect(GoodJob).to have_received(:_on_thread_error).with(an_object_having_attributes(message: 'escaped'))
      else
        expect(&report).to output(/test-pool: RuntimeError: escaped/).to_stderr
      end
    end
  end

  describe 'posting from inside a task' do
    let(:shape_string) { '1x1f' }

    it 'chains 100 posts without exceeding the limit', :aggregate_failures do
      in_flight = Hash.new(0)
      peak = Hash.new(0)
      lock = Mutex.new
      done = Concurrent::Event.new
      step = lambda do |remaining|
        track_concurrency(in_flight, peak, lock) do
          remaining.zero? ? done.set : executor.post(remaining - 1, &step)
          # Yields while still holding the slot, so the posted task would overlap this one if the limit leaked.
          sleep 0.001
        end
      end
      executor.post(99, &step)

      expect(done.wait(5)).to be(true)
      expect(peak.values).to eq([1])
      wait_until { executor.ready_worker_count == 1 }
    end
  end

  describe 'posting from many threads' do
    let(:shape_string) { '3x4f' }

    it 'runs every task exactly once without exceeding the limit', :aggregate_failures do
      runs = Concurrent::Map.new
      in_flight = Hash.new(0)
      peak = Hash.new(0)
      lock = Mutex.new
      latch = Concurrent::CountDownLatch.new(500)
      posters = Array.new(10) do |t|
        Thread.new do
          50.times do |i|
            job = lambda do
              track_concurrency(in_flight, peak, lock) do
                runs.compute([t, i]) { |count| (count || 0) + 1 }
                sleep 0.001
              end
              latch.count_down
            end
            # The pool discards tasks once every reactor is full, so posters retry like GoodJob's next poll would.
            sleep 0.001 until executor.post(&job)
          end
        end
      end
      posters.each(&:join)

      expect(latch.wait(5)).to be(true)
      expect(runs.size).to eq(500)
      expect(runs.values.uniq).to eq([1])
      expect(peak.values).to all(be <= 4)
      wait_until { executor.ready_worker_count == 12 }
    end
  end

  describe 'lifecycle' do
    it 'is running until shut down' do
      expect(executor).to have_attributes(running?: true, shuttingdown?: false, shutdown?: false)
    end

    it 'finishes in-flight and queued tasks on shutdown, then refuses new posts', :aggregate_failures do
      started = Thread::Queue.new
      7.times { post_blocker(started) }
      wait_until { started.size == 6 }

      executor.shutdown
      expect(executor).to have_attributes(running?: false, shuttingdown?: true, shutdown?: false)
      expect(executor.post { nil }).to be(false)
      expect(executor.wait_for_termination(0.05)).to be(false)

      gates.each(&:close)
      expect(executor.wait_for_termination(2)).to be(true)
      expect(started.size).to eq(7)
      expect(executor).to have_attributes(running?: false, shuttingdown?: false, shutdown?: true)
    end

    context 'when waiting for a reactor that is still busy' do
      before(:each) do
        started = Thread::Queue.new
        post_blocker(started)
        wait_until { started.size == 1 }
        executor.shutdown
      end

      it 'lets Timeout interrupt wait_for_termination', :aggregate_failures do
        expect { Timeout.timeout(0.1) { executor.wait_for_termination } }.to raise_error(Timeout::Error)
        expect(executor).to be_shuttingdown
      end

      it 'lets an exception raised into the waiting thread propagate', :aggregate_failures do
        interrupted = Class.new(StandardError)
        waiter = Thread.new { executor.wait_for_termination }
        waiter.report_on_exception = false
        wait_until { waiter.status == 'sleep' }
        waiter.raise(interrupted)

        expect { waiter.join(1) }.to raise_error(interrupted)
        expect(executor).to be_shuttingdown
      end
    end

    it 'stops a blocked executor on kill', :aggregate_failures do
      started = Thread::Queue.new
      post_blocker(started)
      wait_until { started.size == 1 }

      executor.kill

      expect(executor.wait_for_termination(1)).to be(true)
      expect(executor).to be_shutdown
    end

    it 'names its stats' do
      expect(executor.stats_extras).to eq(reactors: 2, fibers_per_reactor: 3)
    end
  end

  # A forking server (Puma's preload_app!) forks after GoodJob started. Only the forking thread survives in the child.
  # As concurrent-ruby's thread pool does, an executor running at the fork keeps running there, with fresh reactors
  # from the first post, while one shut down, or shutting down, at the fork counts as terminated.
  describe 'in a forked child' do
    # Runs the block in a forked child and returns what it returned, or raises if the child hangs.
    def in_child(timeout: 10)
      reader, writer = IO.pipe
      pid = fork do
        reader.close
        writer.write(Marshal.dump(yield))
      rescue Exception => error # rubocop:disable Lint/RescueException
        writer.write(Marshal.dump("#{error.class}: #{error.message}"))
      ensure
        writer.close
        exit!(0)
      end
      writer.close
      raise 'child hung' unless reader.wait_readable(timeout)

      Marshal.load(reader.read) # rubocop:disable Security/MarshalLoad
    ensure
      if pid
        Process.kill('KILL', pid) unless Process.wait(pid, Process::WNOHANG)
        Process.wait(pid) rescue nil # rubocop:disable Style/RescueModifier
      end
      reader&.close
    end

    # The lifecycle predicates, as GoodJob's scheduler reads them.
    def lifecycle
      { running: executor.running?, shuttingdown: executor.shuttingdown?, shutdown: executor.shutdown? }
    end

    # The names of the live reactor threads, once every thread has named itself.
    def reactor_threads
      wait_until { (Thread.list - [Thread.current]).none? { |thread| thread.name.nil? } }
      Thread.list.filter_map { |thread| thread.name if thread.name&.start_with?('test-pool-reactor-') }.sort
    end

    context 'when it was running' do
      before :each do
        started = Thread::Queue.new
        post_blocker(started)
        wait_until { started.size == 1 }
      end

      it 'keeps running on fresh reactors, started on first use, and runs tasks there', :aggregate_failures do
        states = in_child do
          before = { **lifecycle, ready: executor.ready_worker_count, fibers: executor.running_fibers.size,
                     threads: Thread.list.size, }
          ran = Concurrent::Event.new
          ran_on = nil
          posted = executor.post do
            ran_on = Thread.current.name
            ran.set
          end
          ran.wait(2)
          wait_until { executor.ready_worker_count == 6 }
          after = { posted:, ran_on:, **lifecycle, ready: executor.ready_worker_count,
                    reactor_threads:, }
          executor.shutdown
          { before:, after:, terminated: executor.wait_for_termination(2), **lifecycle }
        end

        expect(states).to match(
          before: { running: true, shuttingdown: false, shutdown: false, ready: 6, fibers: 0, threads: 3 },
          after: { posted: true, ran_on: match(/\Atest-pool-reactor-\d\z/), running: true, shuttingdown: false,
                   shutdown: false, ready: 6, reactor_threads: %w[test-pool-reactor-0 test-pool-reactor-1], },
          terminated: true, running: false, shuttingdown: false, shutdown: true
        )
      end

      it 'shuts down and kills at once without rebuilding anything', :aggregate_failures do
        states = in_child do
          executor.shutdown
          shut = lifecycle
          terminated = executor.wait_for_termination(0)
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          executor.kill
          killed_in = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
          { shut:, terminated:, killed_quickly: killed_in < 0.5, posted: executor.post { nil },
            threads: Thread.list.size, }
        end

        expect(states).to eq(shut: { running: false, shuttingdown: false, shutdown: true }, terminated: true,
                             killed_quickly: true, posted: false, threads: 1)
      end
    end

    context 'when it was shut down' do
      before :each do
        executor.shutdown
        executor.wait_for_termination(2)
      end

      it 'stays shut down and takes no tasks', :aggregate_failures do
        states = in_child do
          { **lifecycle, posted: executor.post { nil }, terminated: executor.wait_for_termination(0),
            threads: Thread.list.size, }
        end

        expect(states).to eq(running: false, shuttingdown: false, shutdown: true, posted: false, terminated: true,
                             threads: 1)
      end
    end

    context 'when it was shutting down' do
      before :each do
        started = Thread::Queue.new
        post_blocker(started)
        wait_until { started.size == 1 }
        executor.shutdown
      end

      it 'counts as terminated and takes no tasks', :aggregate_failures do
        states = in_child do
          { **lifecycle, terminated: executor.wait_for_termination(0), fibers: executor.running_fibers,
            posted: executor.post { nil }, threads: Thread.list.size, }
        end

        expect(states).to eq(running: false, shuttingdown: false, shutdown: true, terminated: true, fibers: [],
                             posted: false, threads: 1)
      end
    end
  end
end
