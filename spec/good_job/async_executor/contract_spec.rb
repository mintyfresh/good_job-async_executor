# frozen_string_literal: true

require 'rails_helper'

RSpec.describe 'The executor contract with GoodJob::Scheduler' do
  # Every method GoodJob's scheduler calls on its executor directly. Concurrent's `Future` and `ScheduledTask` only
  # call `post`.
  def self.executor_methods
    %i[post running? shuttingdown? shutdown? shutdown kill wait_for_termination ready_worker_count]
  end

  # The arity of the method as written, beneath the runtime signature wrapper Tapioca's RBS translation adds.
  def self.written_arity(method)
    signature = T::Utils.signature_for_method(method)
    (signature ? signature.method : method).arity
  end

  it 'lists every method the scheduler source calls on its executor' do
    source = File.read(File.join(Gem.loaded_specs['good_job'].full_gem_path, 'lib/good_job/scheduler.rb'))
    # Only the scheduler itself: its thread pool subclass calls Java methods on its own `@executor`, and
    # `Rails.application.executor` is not the pool.
    scheduler_source = source.split('class ThreadPoolExecutor').first
    called = scheduler_source.scan(/(?<![\w.])@?executor\.(\w+[?!]?)/).flatten.map(&:to_sym).uniq

    expect(self.class.executor_methods).to include(*(called - Object.instance_methods))
  end

  executor_methods.each do |method_name|
    it "answers #{method_name} with the thread pool's arity" do
      expected = GoodJob::Scheduler::ThreadPoolExecutor.instance_method(method_name).arity

      expect(self.class.written_arity(GoodJob::AsyncExecutor::Executor.instance_method(method_name))).to eq(expected)
    end
  end

  describe 'a scheduler with a fiber shape' do
    subject(:scheduler) do
      GoodJob::Scheduler.new(GoodJob::JobPerformer.new('io'), async_shape: shape)
    end

    let(:shape) { GoodJob::AsyncExecutor::QueueShape.parse('2x5f', default_threads: 5) }

    after :each do
      scheduler.shutdown(timeout: 5)
      # Unregisters it; `prune` takes candidates only since GoodJob 4.24.
      GoodJob::Scheduler.instances.delete(scheduler)
    end

    it 'counts fibers as threads and adds the shape to its stats' do
      expect(scheduler.stats).to include(max_threads: 10, available_threads: 10, active_threads: 0,
                                         reactors: 2, fibers_per_reactor: 5)
    end

    it 'names its shape' do
      expect(scheduler.name).to eq('GoodJob::Scheduler(queues=io max_fibers=10 reactors=2)')
      expect(scheduler.stats[:name]).to include('max_fibers=10 reactors=2')
    end

    it 'runs on the fiber executor' do
      expect(scheduler.send(:executor)).to be_a(GoodJob::AsyncExecutor::Executor)
    end
  end

  describe 'a scheduler without a shape' do
    subject(:scheduler) { GoodJob::Scheduler.new(GoodJob::JobPerformer.new('io'), max_threads: 3) }

    after :each do
      scheduler.shutdown(timeout: 5)
      # Unregisters it; `prune` takes candidates only since GoodJob 4.24.
      GoodJob::Scheduler.instances.delete(scheduler)
    end

    it 'keeps GoodJob thread pool, name and stats' do
      expect(scheduler.send(:executor)).to be_a(GoodJob::Scheduler::ThreadPoolExecutor)
      expect(scheduler.name).to eq('GoodJob::Scheduler(queues=io max_threads=3)')
      expect(scheduler.stats).not_to include(:reactors)
    end
  end
end
