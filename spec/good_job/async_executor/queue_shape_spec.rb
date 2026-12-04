# frozen_string_literal: true

require 'rails_helper'

RSpec.describe GoodJob::AsyncExecutor::QueueShape do
  describe '.parse' do
    subject(:shape) { described_class.parse(input, default_threads: 3) }

    context 'with nil' do
      let(:input) { nil }

      it { is_expected.to have_attributes(threads: 3, reactors: nil, fibers_per_reactor: nil, fibers?: false) }
    end

    context 'with an empty string' do
      let(:input) { '' }

      it { is_expected.to have_attributes(threads: 3, fibers?: false) }
    end

    context 'with a thread count' do
      let(:input) { '5' }

      it { is_expected.to have_attributes(threads: 5, reactors: nil, fibers_per_reactor: nil, max_concurrency: 5) }
    end

    context 'with a fiber count' do
      let(:input) { '500f' }

      it do
        expect(shape).to have_attributes(threads: nil, reactors: 1, fibers_per_reactor: 500, fibers?: true,
                                         max_concurrency: 500)
      end
    end

    context 'with reactors and fibers' do
      let(:input) { '5x100f' }

      it do
        expect(shape).to have_attributes(threads: nil, reactors: 5, fibers_per_reactor: 100, fibers?: true,
                                         max_concurrency: 500)
      end
    end

    %w[5x x5f 0f 5x0f f -1 5f5 0].each do |bad|
      context "with #{bad.inspect}" do
        let(:input) { bad }

        it 'raises naming the input' do
          expect { shape }.to raise_error(ArgumentError, /#{Regexp.escape(bad.inspect)}/)
        end
      end
    end
  end

  describe '.reject_fiber_suffix!' do
    it 'raises naming the setting for a fiber suffix' do
      expect { described_class.reject_fiber_suffix!('100f', setting: 'GOOD_JOB_THREADS') }
        .to raise_error(ArgumentError, /GOOD_JOB_THREADS/)
    end

    it 'raises for an upper-case fiber suffix' do
      expect { described_class.reject_fiber_suffix!('100F', setting: 'GOOD_JOB_THREADS') }
        .to raise_error(ArgumentError, /GOOD_JOB_THREADS/)
      expect { described_class.reject_fiber_suffix!('5X100F', setting: 'GOOD_JOB_THREADS') }
        .to raise_error(ArgumentError, /GOOD_JOB_THREADS/)
    end

    it 'returns nil for a plain number' do
      expect(described_class.reject_fiber_suffix!('100', setting: 'GOOD_JOB_THREADS')).to be_nil
    end
  end
end
