# frozen_string_literal: true

require 'rails_helper'

RSpec.describe GoodJob::AsyncExecutor::WorkerPool do
  include GoodJobHelpers

  def configuration_for(queues, threads: 7)
    GoodJob::Configuration.new({ queues:, threads: }, env: {})
  end

  let(:configuration) { configuration_for(queues) }

  def helpers(configuration)
    {
      threads: GoodJob::AsyncExecutor.worker_threads_count(configuration),
      fibers: GoodJob::AsyncExecutor.worker_fibers_count(configuration),
      reactors: GoodJob::AsyncExecutor.worker_reactor_threads_count(configuration),
      concurrency: GoodJob::AsyncExecutor.worker_concurrency(configuration),
    }
  end

  describe 'GoodJob::AsyncExecutor.worker_pools' do
    subject(:pools) { GoodJob::AsyncExecutor.worker_pools(configuration) }

    context 'with a thread count' do
      let(:queues) { 'default:5' }

      it 'is one thread pool' do
        expect(pools).to contain_exactly(
          have_attributes(queues: ['default'], threads?: true, fibers?: false, concurrency: 5)
        )
        expect(helpers(configuration)).to eq(threads: 5, fibers: 0, reactors: 0, concurrency: 5)
      end
    end

    context 'with a fiber count' do
      let(:queues) { 'io:500f' }

      it 'is one fiber pool on one reactor' do
        expect(pools).to contain_exactly(
          have_attributes(queues: ['io'], threads?: false, fibers?: true, concurrency: 500,
                          shape: GoodJob::AsyncExecutor::QueueShape.parse('500f', default_threads: 1))
        )
        expect(helpers(configuration)).to eq(threads: 0, fibers: 500, reactors: 1, concurrency: 500)
      end
    end

    context 'with reactors and fibers' do
      let(:queues) { 'io:5x100f' }

      it 'counts every fiber on every reactor' do
        expect(pools).to contain_exactly(have_attributes(queues: ['io'], fibers?: true, concurrency: 500))
        expect(helpers(configuration)).to eq(threads: 0, fibers: 500, reactors: 5, concurrency: 500)
      end
    end

    context 'with mixed segments' do
      let(:queues) { '+latency:2;io,downloads:5x100f;*:3' }

      it 'reads each segment, stripping the ordering prefix and keeping the wildcard' do
        expect(pools).to match(
          [
            have_attributes(queues: ['latency'], threads?: true, concurrency: 2),
            have_attributes(queues: %w[io downloads], fibers?: true, concurrency: 500),
            have_attributes(queues: ['*'], threads?: true, concurrency: 3),
          ]
        )
        expect(helpers(configuration)).to eq(threads: 5, fibers: 500, reactors: 5, concurrency: 505)
      end
    end

    context 'with excluded queues' do
      let(:queues) { '-mice, elephants:2' }

      it 'keeps the exclusion prefix as written' do
        expect(pools.map(&:queues)).to eq([%w[-mice elephants]])
      end
    end

    context 'without a count' do
      let(:queues) { 'default;io:10f' }

      it 'gives the segment the default thread count' do
        expect(pools.first).to have_attributes(queues: ['default'], threads?: true, concurrency: 7)
        expect(helpers(configuration)).to eq(threads: 7, fibers: 10, reactors: 1, concurrency: 17)
      end
    end

    context 'with an invalid count' do
      let(:queues) { 'default:2;io:0f' }

      it 'raises as building the schedulers does' do
        message = /Invalid queue segment "io:0f"/
        expect { pools }.to raise_error(ArgumentError, message)
        expect { GoodJob::AsyncExecutor.worker_concurrency(configuration) }.to raise_error(ArgumentError, message)
        expect { GoodJob::MultiScheduler.from_configuration(configuration) }.to raise_error(ArgumentError, message)
      end
    end

    context 'with pipe-delimited subprocess pools' do
      let(:queues) { 'default:2;io:3x10f|downloads:50f' }

      it 'flattens the pools, as GoodJob does in one process' do
        expect(pools.map(&:queues)).to eq([['default'], ['io'], ['downloads']])
        expect(helpers(configuration)).to eq(threads: 2, fibers: 80, reactors: 4, concurrency: 82)
      end

      it "reads one subprocess's pools from its configuration" do
        subprocess_configs = configuration.subprocess_configs

        expect(helpers(subprocess_configs[0])).to eq(threads: 2, fibers: 30, reactors: 3, concurrency: 32)
        expect(helpers(subprocess_configs[1])).to eq(threads: 0, fibers: 50, reactors: 1, concurrency: 50)
      end
    end

    it 'reads GoodJob.configuration by default' do
      good_job_configuration(queues: 'default:2;io:4x5f')

      expect(GoodJob::AsyncExecutor.worker_pools.map(&:concurrency)).to eq([2, 20])
      expect(GoodJob::AsyncExecutor.worker_concurrency).to eq(22)
    end

    it 'does not need fiber isolation' do
      ActiveSupport::IsolatedExecutionState.isolation_level = :thread

      expect(GoodJob::AsyncExecutor.worker_concurrency(configuration_for('io:5f'))).to eq(5)
    ensure
      ActiveSupport::IsolatedExecutionState.isolation_level = :fiber
    end
  end

  describe 'matching the schedulers GoodJob builds' do
    let(:multi_scheduler) do
      GoodJob::MultiScheduler.from_configuration(configuration, capsule: GoodJob::Capsule.new(configuration:))
    end
    # Each scheduler's queues (without the ordering `+`), size and fiber shape.
    let(:built) do
      multi_scheduler.schedulers.map(&:stats).map do |stats|
        [stats[:queues].to_s.delete_prefix('+'), *stats.values_at(:max_threads, :reactors, :fibers_per_reactor)]
      end
    end

    after :each do
      multi_scheduler.shutdown(timeout: 5)
    end

    {
      'mixed segments'           => '+latency:2;io,downloads:3x4f;mixed;*:3',
      'thread segments only'     => 'default:3;mailers',
      'pipe-delimited pools'     => 'default:2;io:2x3f|downloads:4f',
      'a segment without queues' => 'default:2;:3;io:4f',
    }.each do |description, queue_string|
      context "with #{description}" do
        let(:queues) { queue_string }

        it 'reports the same queues and sizes as each scheduler' do
          reported = GoodJob::AsyncExecutor.worker_pools(configuration).map do |pool|
            [pool.queues.join(','), pool.concurrency, pool.shape.reactors, pool.shape.fibers_per_reactor]
          end

          expect(reported).to eq(built)
        end
      end
    end
  end
end
