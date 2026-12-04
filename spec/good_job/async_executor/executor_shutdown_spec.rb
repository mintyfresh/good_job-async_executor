# frozen_string_literal: true

require 'concurrent'
require 'good_job/async_executor/executor'

RSpec.describe GoodJob::AsyncExecutor::Executor do
  subject(:executor) do
    described_class.new(shape:, name: 'shutdown-pool', shutdown_timeout: -> { shutdown_timeout },
                        on_abandon: -> (fibers) { abandoned << [Thread.current, fibers] })
  end

  let(:shape) { GoodJob::AsyncExecutor::QueueShape.parse(shape_string, default_threads: 1) }
  let(:shape_string) { '2x3f' }
  let(:shutdown_timeout) { 1 }
  let(:abandoned) { Thread::Queue.new }

  # Lets tasks stuck in a CPU loop return, so `after` can stop every reactor.
  let(:release) { Concurrent::AtomicBoolean.new }

  # Threads a spec started that must not outlive it.
  let(:spawned) { [] }

  # Puts the process-wide hard stop timeout back, as an example may change it.
  around :each do |example|
    saved = GoodJob::AsyncExecutor.instance_variable_get(:@hard_stop_timeout)
    example.run
  ensure
    GoodJob::AsyncExecutor.hard_stop_timeout = saved
  end

  after :each do
    release.make_true
    spawned.each(&:kill)
    executor.kill
    raise 'Executor did not terminate' unless executor.wait_for_termination(5)
  ensure
    Thread.list.select { |thread| thread.name&.start_with?('shutdown-pool-reactor-') }.each(&:kill)
  end

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # Polls until the block is truthy, failing after the timeout.
  def wait_until(timeout: 2)
    deadline = now + timeout
    until yield
      raise 'Timed out waiting for condition' if now > deadline

      sleep 0.005
    end
  end

  def reactor_thread(index)
    Thread.list.find { |thread| thread.name == "shutdown-pool-reactor-#{index}" }
  end

  # Posts a task that spins without ever yielding until `release` is set, and returns its fiber once it is running.
  # Its `ensure` pushes onto `unwound`, if given.
  def post_stuck_task(unwound = nil)
    fiber = Concurrent::IVar.new
    flag = release
    executor.post do
      fiber.set(Fiber.current)
      loop { break if flag.true? }
    ensure
      unwound&.push(true)
    end
    fiber.value(1) || raise('stuck task did not start')
  end

  describe 'shutdown' do
    it 'lets in-flight tasks finish and refuses new ones', :aggregate_failures do
      finished = Thread::Queue.new
      3.times do
        executor.post do
          sleep 0.2
          finished << true
        end
      end

      executor.shutdown

      expect(executor.post { nil }).to be(false)
      expect(executor.wait_for_termination(2)).to be(true)
      expect(finished.size).to eq(3)
    end

    context 'with tasks queued but not started' do
      let(:shape_string) { '1x1f' }

      # concurrent-ruby's thread pool keeps handing queued tasks to its workers after `shutdown`, and stops them only
      # once its queue is empty, so the accepted backlog still runs.
      it 'still runs them', :aggregate_failures do
        ran = Thread::Queue.new
        executor.post { sleep 0.1 }
        expect(executor.post { ran << true }).to be(true)

        executor.shutdown

        expect(executor.wait_for_termination(2)).to be(true)
        expect(ran.size).to eq(1)
      end
    end
  end

  describe 'kill' do
    context 'with tasks that yield' do
      it 'stops each with Async::Stop, runs its ensure blocks and abandons nothing', :aggregate_failures do
        stopped = Thread::Queue.new
        cleaned = Thread::Queue.new
        6.times do
          executor.post do
            sleep 10
          rescue Async::Stop => error
            stopped << error
            raise
          ensure
            cleaned << true
          end
        end
        wait_until { executor.running_fibers.size == 6 }

        started_at = now
        executor.kill

        expect(now - started_at).to be < 1
        expect(executor.wait_for_termination(1)).to be(true)
        expect(Array.new(stopped.size) { stopped.pop }).to all(be_a(Async::Stop)).and(have_attributes(size: 6))
        expect(cleaned.size).to eq(6)
        expect(abandoned).to be_empty
        expect(executor).to be_shutdown
      end
    end

    context 'with tasks queued but not started' do
      let(:shape_string) { '1x1f' }

      it 'drops them, after shutdown too, as concurrent-ruby does', :aggregate_failures do
        ran = Concurrent::AtomicBoolean.new
        executor.post { sleep 10 }
        executor.post { ran.make_true }
        wait_until { executor.running_fibers.size == 1 }

        executor.shutdown
        executor.kill

        expect(executor.wait_for_termination(1)).to be(true)
        expect(ran).to be_false
        expect(abandoned).to be_empty
      end
    end

    context 'with a task stuck in a CPU loop' do
      let(:shape_string) { '2x2f' }
      let(:shutdown_timeout) { 0.3 }

      it 'kills its reactor after shutdown_timeout and hands its fiber to on_abandon', :aggregate_failures do
        stuck = post_stuck_task
        cooperative = Thread::Queue.new
        executor.post do
          sleep 10
        ensure
          cooperative << true
        end
        wait_until { executor.running_fibers.size == 2 }
        expect(executor.running_fibers).to include(stuck)

        started_at = now
        executor.kill
        elapsed = now - started_at

        expect(elapsed).to be_between(0.3, 0.8)
        expect(abandoned.size).to eq(1)
        expect(abandoned.pop(timeout: 0)).to eq([Thread.current, [stuck]])
        expect(cooperative.size).to eq(1)
        expect(executor.wait_for_termination(0)).to be(true)
        expect(executor).to have_attributes(shutdown?: true, running?: false, shuttingdown?: false)
        wait_until(timeout: 0.5) { reactor_thread(0).nil? }
        expect(executor.running_fibers).to be_empty
      end
    end

    context 'with a stuck task and a hook that inspects the moment it runs' do
      subject(:executor) do
        described_class.new(shape:, name: 'shutdown-pool', shutdown_timeout: -> { 0.1 }, on_abandon: lambda { |fibers|
          seen << { thread: reactor_thread(0), unwound: unwound.size, shutdown: executor.shutdown?, fibers: }
        })
      end

      let(:shape_string) { '1x1f' }
      let(:seen) { Thread::Queue.new }
      let(:unwound) { Thread::Queue.new }

      it 'runs the hook after the reactor thread died and the fiber unwound, before reporting terminated',
         :aggregate_failures do
        stuck = post_stuck_task(unwound)

        executor.kill

        expect(seen.pop(timeout: 0)).to eq(thread: nil, unwound: 1, shutdown: false, fibers: [stuck])
        expect(executor).to be_shutdown
      end
    end

    context 'when killed from two threads at once' do
      subject(:executor) do
        described_class.new(shape:, name: 'shutdown-pool', shutdown_timeout: -> { 0.1 }, on_abandon: lambda { |_fibers|
          calls.increment
          sleep 0.3
        })
      end

      let(:shape_string) { '1x1f' }
      let(:calls) { Concurrent::AtomicFixnum.new }

      it 'abandons each reactor once', :aggregate_failures do
        post_stuck_task

        killers = Array.new(2) { Thread.new { executor.kill } }
        spawned.concat(killers)

        expect(killers.map { |killer| killer.join(2) }).to all(be_a(Thread))
        expect(calls.value).to eq(1)
        expect(executor.wait_for_termination(1)).to be(true)
      end
    end

    context 'with an on_abandon hook that raises' do
      subject(:executor) do
        described_class.new(shape:, name: 'shutdown-pool', shutdown_timeout: -> { 0.1 },
                            on_abandon: -> (_fibers) { raise 'hook boom' }, on_error: -> (error) { errors << error })
      end

      let(:shape_string) { '1x1f' }
      let(:errors) { Thread::Queue.new }

      it 'reports the error and still kills the reactor', :aggregate_failures do
        post_stuck_task

        executor.kill

        expect(errors.pop(timeout: 0).message).to eq('hook boom')
        expect(executor.wait_for_termination(0)).to be(true)
      end
    end

    # After GoodJob's own wait, kill gives stopped tasks the hard stop timeout to unwind, or shutdown_timeout when that
    # is shorter, before killing their reactors.
    context 'with a stuck task and a hard_stop_timeout shorter than shutdown_timeout' do
      let(:shape_string) { '1x1f' }
      let(:shutdown_timeout) { 3 }

      before(:each) { GoodJob::AsyncExecutor.hard_stop_timeout = 0.3 }

      it 'kills the reactor after hard_stop_timeout', :aggregate_failures do
        stuck = post_stuck_task

        started_at = now
        executor.kill

        expect(now - started_at).to be_between(0.3, 0.8)
        expect(abandoned.pop(timeout: 0)).to eq([Thread.current, [stuck]])
        expect(executor.wait_for_termination(0)).to be(true)
      end
    end

    context 'with a stuck task and a shutdown_timeout shorter than hard_stop_timeout' do
      let(:shape_string) { '1x1f' }
      let(:shutdown_timeout) { 0.3 }

      before(:each) { GoodJob::AsyncExecutor.hard_stop_timeout = 3 }

      it 'kills the reactor after shutdown_timeout', :aggregate_failures do
        post_stuck_task

        started_at = now
        executor.kill

        expect(now - started_at).to be_between(0.3, 0.8)
        expect(abandoned.size).to eq(1)
      end
    end

    # GoodJob's default shutdown_timeout is -1 ("wait forever"), but kill never hangs.
    [-1, nil].each do |timeout|
      context "with shutdown_timeout #{timeout.inspect} and a stuck task" do
        let(:shape_string) { '1x1f' }
        let(:shutdown_timeout) { timeout }

        before(:each) { GoodJob::AsyncExecutor.hard_stop_timeout = 0.3 }

        it 'kills the reactor after hard_stop_timeout instead of waiting forever', :aggregate_failures do
          stuck = post_stuck_task

          started_at = now
          executor.kill

          expect(now - started_at).to be_between(0.3, 0.8)
          expect(abandoned.pop(timeout: 0)).to eq([Thread.current, [stuck]])
          expect(executor.wait_for_termination(0)).to be(true)
        end
      end
    end

    it 'reads shutdown_timeout and hard_stop_timeout at kill time', :aggregate_failures do
      reads = Concurrent::AtomicFixnum.new
      lazy = described_class.new(shape:, name: 'lazy-pool', shutdown_timeout: -> { reads.increment && -1 })
      started = Concurrent::Event.new
      flag = release
      lazy.post { started.set && loop { break if flag.true? } }
      started.wait(1)
      GoodJob::AsyncExecutor.hard_stop_timeout = 0.2

      expect(reads.value).to eq(0)
      started_at = now
      lazy.kill
      expect(now - started_at).to be_between(0.2, 0.7)
      expect(reads.value).to eq(1)
      expect(lazy.wait_for_termination(1)).to be(true)
    end
  end
end
