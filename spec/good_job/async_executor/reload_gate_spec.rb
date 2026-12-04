# frozen_string_literal: true

require 'concurrent'
require 'active_support'
require 'active_support/dependencies'
require 'good_job/async_executor/executor'
require 'good_job/async_executor/reload_gate'

# The executor's side of development reloading, against a real `ShareLock` of its own in place of Rails' interlock.
# A code change is a flag the spec sets; the reload is recorded. The dummy-app specs in spec/integration/reloading_spec
# cover the same with Rails' own reloader.
RSpec.describe GoodJob::AsyncExecutor::ReloadGate do
  subject(:executor) do
    GoodJob::AsyncExecutor::Executor.new(shape:, name: 'gate-pool', reload_gate:,
                                         shutdown_timeout: -> { shutdown_timeout },
                                         on_abandon: -> (fibers) { abandoned << fibers })
  end

  let(:shape) { GoodJob::AsyncExecutor::QueueShape.parse(shape_string, default_threads: 1) }
  let(:shape_string) { '1x3f' }
  let(:shutdown_timeout) { 0.3 }
  let(:reload_gate) { described_class }
  let(:interlock) { ActiveSupport::Dependencies::Interlock.new }
  let(:pending) { Concurrent::AtomicBoolean.new }
  # [thread, shares that thread held] for each reload.
  let(:reloads) { Thread::Queue.new }
  let(:abandoned) { Thread::Queue.new }
  let(:release) { Concurrent::AtomicBoolean.new }
  let(:spawned) { [] }

  # Puts the process-wide hard stop timeout back, as an example may change it.
  around :each do |example|
    saved = GoodJob::AsyncExecutor.instance_variable_get(:@hard_stop_timeout)
    example.run
  ensure
    GoodJob::AsyncExecutor.hard_stop_timeout = saved
  end

  before :each do
    allow(described_class).to receive_messages(interlock:)
    allow(described_class).to receive(:reload_pending?) { pending.true? }
    allow(described_class).to receive(:reload!) do
      reloads << [Thread.current, shares(Thread.current)]
      pending.make_false
    end
    allow(interlock).to receive(:start_running).and_call_original
    allow(interlock).to receive(:done_running).and_call_original
  end

  after :each do
    release.make_true
    spawned.each(&:kill)
    executor.kill
    raise 'Executor did not terminate' unless executor.wait_for_termination(5)
  ensure
    Thread.list.select { |thread| thread.name&.start_with?('gate-pool-') }.each(&:kill)
  end

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  def wait_until(timeout: 2)
    deadline = now + timeout
    until yield
      raise 'Timed out waiting for condition' if now > deadline

      sleep 0.005
    end
  end

  # Shares `thread` holds on the interlock.
  def shares(thread)
    interlock.raw_state { |threads| threads.dig(thread, :sharing) }.to_i
  end

  # Every thread holding a share, with how many.
  def sharers
    interlock.raw_state do |threads|
      threads.filter_map do |thread, state|
        [thread, state[:sharing]] if state[:sharing].positive?
      end.to_h
    end
  end

  # Whether another thread can take the interlock to unload within `timeout`, as a reload would.
  def unloadable?(timeout: 1)
    unloader = Thread.new do
      interlock.start_unloading
      interlock.done_unloading
      true
    end
    spawned << unloader
    unloader.join(timeout)&.value == true
  end

  def reactor_thread(index = 0)
    Thread.list.find { |thread| thread.name == "gate-pool-reactor-#{index}" && thread.alive? }
  end

  # Posts a task that records it started, then sleeps until `release`.
  def post_sleeper(log, label)
    flag = release
    executor.post do
      log << [label, :started, now]
      sleep 0.005 until flag.true?
      log << [label, :finished, now]
    end
  end

  # Posts a task that spins without ever yielding until `release` is set, and returns its fiber once it runs.
  def post_spinner
    fiber = Concurrent::IVar.new
    flag = release
    executor.post do
      fiber.set(Fiber.current)
      loop { break if flag.true? }
    end
    fiber.value(1) || raise('spinner did not start')
  end

  describe 'the share lock' do
    it 'is held by the reactor thread while it has tasks running, taken once and released once',
       :aggregate_failures do
      seen = Thread::Queue.new
      gate = Concurrent::Event.new
      2.times do
        executor.post do
          seen << shares(Thread.current)
          gate.wait(2)
        end
      end
      wait_until { executor.running_fibers.size == 2 }

      expect(sharers).to eq(reactor_thread => 1)
      expect([seen.pop, seen.pop]).to all(eq(1))

      gate.set
      wait_until { executor.running_fibers.empty? }
      wait_until { sharers.empty? }

      expect(interlock).to have_received(:start_running).once
      expect(interlock).to have_received(:done_running).once
    end

    it 'is not touched by an executor without a reload gate', :aggregate_failures do
      plain = GoodJob::AsyncExecutor::Executor.new(shape:, name: 'gate-pool-plain')
      ran = Concurrent::Event.new
      plain.post { ran.set }

      expect(ran.wait(1)).to be(true)
      plain.shutdown
      expect(plain.wait_for_termination(1)).to be(true)
      expect(interlock).not_to have_received(:start_running)
      expect(described_class).not_to have_received(:reload_pending?)
    end
  end

  describe 'in a forked child' do
    it 'counts no reactor as draining, whatever the parent had draining', :aggregate_failures do
      inside = Concurrent::Event.new
      leave = Concurrent::Event.new
      drainer = Thread.new { described_class.draining { inside.set && leave.wait(5) } }
      spawned << drainer
      inside.wait(1)

      reader, writer = IO.pipe
      pid = fork do
        reader.close
        writer.write(described_class.draining?.inspect)
        writer.close
        exit!(0)
      end
      writer.close
      child_draining = reader.read
      Process.wait(pid)

      expect(described_class.draining?).to be(true)
      expect(child_draining).to eq('false')
    ensure
      leave&.set
      drainer&.join(1)
      reader&.close
    end

    it 'keeps a running executor running, with a fresh watchdog', :aggregate_failures do
      executor
      watchdog = -> { Thread.list.find { |thread| thread.name == 'gate-pool-reload-watch' } }
      reader, writer = IO.pipe
      pid = fork do
        reader.close
        running = executor.running?
        ran = Concurrent::Event.new
        executor.post { ran.set }
        wait_until { watchdog.call }
        result = { running:, ran: ran.wait(2), watchdog: watchdog.call.alive? }
        executor.shutdown
        writer.write(Marshal.dump(result.merge(terminated: executor.wait_for_termination(2))))
      rescue Exception => error # rubocop:disable Lint/RescueException
        writer.write(Marshal.dump("#{error.class}: #{error.message}"))
      ensure
        writer.close
        exit!(0)
      end
      writer.close
      raise 'child hung' unless reader.wait_readable(10)

      expect(Marshal.load(reader.read)).to eq(running: true, ran: true, watchdog: true, terminated: true) # rubocop:disable Security/MarshalLoad
    ensure
      if pid
        Process.kill('KILL', pid) unless Process.wait(pid, Process::WNOHANG)
        Process.wait(pid) rescue nil # rubocop:disable Style/RescueModifier
      end
      reader&.close
    end
  end

  describe 'draining' do
    it 'starts no queued task while a reload is pending, then reloads holding no share and resumes',
       :aggregate_failures do
      log = Thread::Queue.new
      post_sleeper(log, :first)
      wait_until { log.size == 1 }

      pending.make_true
      executor.post { log << [:second, :started, now] }
      sleep 0.2

      expect(log.size).to eq(1)
      expect(reloads).to be_empty

      release.make_true
      wait_until { log.size == 3 }

      entries = Array.new(log.size) { log.pop }
      expect(entries.map { |label, event, _| [label, event] })
        .to eq([%i[first started], %i[first finished], %i[second started]])
      expect(reloads.pop(timeout: 0)).to eq([reactor_thread, 0])
    end

    it 'never drains with no change pending' do
      events = []
      subscriber = ActiveSupport::Notifications.subscribe('reload_drain.good_job') { events << true }
      done = Concurrent::AtomicFixnum.new
      200.times { sleep 0.001 until executor.post { done.increment } }
      wait_until { done.value == 200 }

      expect(events).to be_empty
    ensure
      ActiveSupport::Notifications.unsubscribe(subscriber)
    end

    context 'when in-flight tasks yield but outlast shutdown_timeout' do
      it 'stops them with Async::Stop on the same reactor, then reloads and resumes', :aggregate_failures do
        stopped = Thread::Queue.new
        executor.post do
          sleep 10
        rescue Async::Stop
          stopped << now
          raise
        end
        wait_until { executor.running_fibers.size == 1 }
        thread = reactor_thread

        pending.make_true
        resumed = Concurrent::IVar.new
        started_at = now
        executor.post { resumed.set([Thread.current, now]) }

        expect(resumed.value(2)).not_to be_nil
        expect(stopped.pop(timeout: 0) - started_at).to be_between(0.3, 0.6)
        expect(resumed.value.first).to eq(thread)
        expect(abandoned).to be_empty
        expect(reloads.size).to eq(1)
      end
    end

    context 'when one reactor reloads while another is busy with nothing queued' do
      let(:shape_string) { '2x1f' }

      it 'drains the busy one too, so the reload waits for it at most its drain timeout', :aggregate_failures do
        allow(described_class).to receive(:reload!) do
          # A real reload waits to unload until every other reactor has given its share back.
          interlock.start_unloading
          interlock.done_unloading
          reloads << [Thread.current, shares(Thread.current)]
          pending.make_false
        end
        stopped = Thread::Queue.new
        executor.post do
          sleep 10
        rescue Async::Stop
          stopped << now
          raise
        end
        wait_until { executor.running_fibers.size == 1 }

        pending.make_true
        started_at = now
        resumed = Concurrent::IVar.new
        executor.post { resumed.set(now) }

        expect(resumed.value(3)).not_to be_nil
        expect(stopped.pop(timeout: 0) - started_at).to be_between(0.3, 1.0)
        expect(reloads.size).to eq(1)
        expect(abandoned).to be_empty
      end
    end

    context 'when an in-flight task never yields' do
      let(:shape_string) { '1x2f' }

      it 'replaces its reactor after twice shutdown_timeout, abandoning its fibers, and the pool keeps running',
         :aggregate_failures do
        spinner = post_spinner
        old_thread = reactor_thread
        expect(sharers).to eq(old_thread => 1)

        pending.make_true
        resumed = Concurrent::IVar.new
        started_at = now
        executor.post { resumed.set([Thread.current, now]) }

        expect(resumed.value(3)).not_to be_nil
        new_thread, resumed_at = resumed.value
        expect(resumed_at - started_at).to be_between(0.6, 1.4)
        expect(abandoned.pop(timeout: 0)).to eq([spinner])
        expect(old_thread).not_to be_alive
        expect(new_thread).not_to eq(old_thread)
        expect(new_thread.name).to eq('gate-pool-reactor-0')
        expect(reloads.pop(timeout: 0)).to eq([new_thread, 0])
        expect(executor).to have_attributes(running?: true, ready_worker_count: 2)

        wait_until { executor.running_fibers.empty? }
        expect(sharers).to be_empty
        expect(unloadable?).to be(true)
      end
    end

    context 'when an in-flight task never yields, with an on_replace hook' do
      subject(:executor) do
        GoodJob::AsyncExecutor::Executor.new(
          shape:, name: 'gate-pool', reload_gate:, shutdown_timeout: -> { shutdown_timeout },
          on_abandon: -> (fibers) { abandoned << fibers },
          on_replace: lambda { |fibers|
            seen << [:replace, fibers, reactor_thread&.alive?]
            -> { seen << [:after_abandon, abandoned.size] }
          }
        )
      end

      let(:shape_string) { '1x2f' }
      let(:seen) { Thread::Queue.new }

      it 'hands it the running fibers before the kill, and runs what it returns once they are abandoned',
         :aggregate_failures do
        spinner = post_spinner
        pending.make_true
        executor.post { nil }

        wait_until(timeout: 3) { seen.size == 2 }
        expect(seen.pop).to eq([:replace, [spinner], true])
        expect(seen.pop).to eq([:after_abandon, 1])
      end
    end

    context 'when an in-flight task never yields and shutdown_timeout is negative' do
      let(:shape_string) { '1x2f' }
      let(:shutdown_timeout) { -1 }

      before(:each) { GoodJob::AsyncExecutor.hard_stop_timeout = 0.3 }

      it 'still replaces its reactor, after twice hard_stop_timeout', :aggregate_failures do
        spinner = post_spinner

        pending.make_true
        resumed = Concurrent::IVar.new
        started_at = now
        executor.post { resumed.set(now) }

        expect(resumed.value(3)).not_to be_nil
        expect(resumed.value - started_at).to be_between(0.6, 1.4)
        expect(abandoned.pop(timeout: 0)).to eq([spinner])
      end
    end
  end

  describe 'failures around a reload' do
    subject(:executor) do
      GoodJob::AsyncExecutor::Executor.new(shape:, name: 'gate-pool', reload_gate:,
                                           shutdown_timeout: -> { shutdown_timeout },
                                           on_error: -> (error) { errors << error })
    end

    let(:errors) { Thread::Queue.new }

    it 'reports a failing reload check, treats it as nothing pending, and keeps the reactor running',
       :aggregate_failures do
      calls = Concurrent::AtomicFixnum.new
      allow(described_class).to receive(:reload_pending?) do
        raise Errno::ENOENT, 'app/jobs/gone.rb' if calls.increment == 1

        false
      end
      ran = Thread::Queue.new
      2.times { |index| executor.post { ran << index } }

      wait_until { ran.size == 2 }
      expect(errors.pop(timeout: 0)).to be_a(Errno::ENOENT)
      expect(executor).to have_attributes(running?: true, ready_worker_count: 3)
    end

    it 'still drains and reloads when a drain subscriber raises', :aggregate_failures do
      subscriber = ActiveSupport::Notifications.subscribe(described_class::DRAIN_EVENT) { raise 'subscriber boom' }
      log = Thread::Queue.new
      post_sleeper(log, :first)
      wait_until { log.size == 1 }

      pending.make_true
      executor.post { log << [:second, :started, now] }
      sleep 0.1
      expect(log.size).to eq(1)

      release.make_true
      wait_until { log.size == 3 }
      expect(Array.new(3) { log.pop }.map { |label, event, _| [label, event] })
        .to eq([%i[first started], %i[first finished], %i[second started]])
      expect(reloads.size).to eq(1)
      expect(errors.pop(timeout: 0).message).to eq('subscriber boom')
      expect(executor).to be_running
    ensure
      ActiveSupport::Notifications.unsubscribe(subscriber)
    end

    # Killing it mid-reload could leave the app half unloaded, so kill waits (up to another kill grace) for it.
    it 'is never stopped or killed by kill while it reloads', :aggregate_failures do
      reloading = Concurrent::Event.new
      finish_reload = Concurrent::Event.new
      reload_ended = Thread::Queue.new
      allow(described_class).to receive(:reload!) do
        reloading.set
        finish_reload.wait(5)
        reload_ended << :completed
      rescue Exception => error # rubocop:disable Lint/RescueException
        reload_ended << error.class
        raise
      end
      log = Thread::Queue.new
      post_sleeper(log, :first)
      wait_until { log.size == 1 }
      pending.make_true
      executor.post { log << [:second, :started, now] }
      release.make_true
      expect(reloading.wait(2)).to be(true)

      killer = Thread.new { executor.kill }
      spawned << killer
      sleep 0.4 # past shutdown_timeout (0.3s)
      finish_reload.set

      expect(killer.join(2)).to eq(killer)
      expect(reload_ended.pop(timeout: 1)).to eq(:completed)
      expect(abandoned).to be_empty
      expect(executor.wait_for_termination(0)).to be(true)
      expect(log.size).to eq(2) # the queued task is dropped, as on any kill
    end

    it 'is never handed over for replacement while it reloads', :aggregate_failures do
      reloading = Concurrent::Event.new
      finish_reload = Concurrent::Event.new
      allow(described_class).to receive(:reload!) do
        reloading.set
        finish_reload.wait(5)
        reloads << [Thread.current, shares(Thread.current)]
        pending.make_false
      end
      log = Thread::Queue.new
      post_sleeper(log, :first)
      wait_until { log.size == 1 }
      pending.make_true
      executor.post { log << [:second, :started, now] }
      reactor = executor.instance_variable_get(:@reactors).first
      wait_until { reactor.draining_since }
      since = reactor.draining_since

      release.make_true
      expect(reloading.wait(2)).to be(true)

      expect(reactor.hand_over_if_stuck!(since)).to be(false)
      finish_reload.set
      wait_until { log.size == 3 }
      expect(reactor).to be_alive
      expect(abandoned).to be_empty
    end
  end

  describe 'every way a reactor ends' do
    let(:shape_string) { '1x2f' }

    # A task that takes a share of its own and is cut off before giving it back, as a Rails `executor.wrap` in a
    # killed fiber would be.
    def post_leaky_spinner
      flag = release
      lock = interlock
      started = Concurrent::Event.new
      executor.post do
        lock.start_running
        started.set
        loop { break if flag.true? }
        lock.done_running
      end
      started.wait(1) || raise('leaky spinner did not start')
    end

    it 'releases the share on shutdown', :aggregate_failures do
      post_sleeper(Thread::Queue.new, :sleeper)
      wait_until { sharers.any? }

      executor.shutdown
      release.make_true

      expect(executor.wait_for_termination(1)).to be(true)
      expect(sharers).to be_empty
      expect(unloadable?).to be(true)
    end

    it 'releases the share on kill, when tasks stop at a yield', :aggregate_failures do
      executor.post { sleep 10 }
      wait_until { sharers.any? }

      executor.kill

      expect(sharers).to be_empty
      expect(unloadable?).to be(true)
    end

    it 'releases every share its thread took, on kill, when the reactor is abandoned', :aggregate_failures do
      post_leaky_spinner
      wait_until { shares(reactor_thread) == 2 }

      executor.kill

      expect(abandoned.size).to eq(1)
      expect(sharers).to be_empty
      expect(unloadable?).to be(true)
    end

    it 'releases every share its thread took, when a drain replaces the reactor', :aggregate_failures do
      post_leaky_spinner
      pending.make_true
      executor.post { nil }

      wait_until(timeout: 3) { abandoned.size == 1 && reloads.size == 1 }

      expect(sharers).to be_empty
      expect(unloadable?).to be(true)
    end

    context 'when the reactor crashes' do
      subject(:executor) do
        GoodJob::AsyncExecutor::Executor.new(shape:, name: 'gate-pool', reload_gate:,
                                             on_error: -> (error) { errors << error })
      end

      let(:errors) { Thread::Queue.new }

      it 'releases the share, and the reactor is replaced', :aggregate_failures do
        gate = Concurrent::Event.new
        lock = interlock
        executor.post do
          lock.start_running # never given back
          gate.wait(5)
        end
        wait_until { sharers.any? }
        allow(described_class).to receive(:reload_pending?).and_raise(NoMemoryError, 'reactor boom')
        executor.post { nil }

        expect(errors.pop(timeout: 2)&.message).to eq('reactor boom')
        expect(errors.pop(timeout: 2)&.message).to eq('gate-pool-reactor-0 exited unexpectedly and was replaced')
        expect(sharers).to be_empty
        expect(unloadable?).to be(true)
      end
    end
  end
end
