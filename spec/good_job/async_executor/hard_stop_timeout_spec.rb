# frozen_string_literal: true

require 'good_job/async_executor/hard_stop'

RSpec.describe GoodJob::AsyncExecutor, '.hard_stop_timeout' do
  let(:variable) { described_class::HARD_STOP_TIMEOUT_VARIABLE }

  around :each do |example|
    saved = [described_class.instance_variable_get(:@hard_stop_timeout), ENV.fetch(variable, nil)]
    described_class.hard_stop_timeout = nil
    ENV.delete(variable)
    example.run
  ensure
    described_class.instance_variable_set(:@hard_stop_timeout, saved[0])
    saved[1].nil? ? ENV.delete(variable) : ENV.store(variable, saved[1])
  end

  it 'is 5 seconds by default' do
    expect(described_class.hard_stop_timeout).to eq(5.0)
  end

  it 'takes any number of seconds from zero up', :aggregate_failures do
    described_class.hard_stop_timeout = 0
    expect(described_class.hard_stop_timeout).to eq(0)

    described_class.hard_stop_timeout = 1.5
    expect(described_class.hard_stop_timeout).to eq(1.5)
  end

  it 'refuses a negative, infinite or non-numeric value, keeping the current one', :aggregate_failures do
    described_class.hard_stop_timeout = 2

    [-0.1, Float::INFINITY, Float::NAN, '3', :soon].each do |value|
      expect { described_class.hard_stop_timeout = value }
        .to raise_error(ArgumentError, /hard_stop_timeout/)
    end
    expect(described_class.hard_stop_timeout).to eq(2)
  end

  it 'goes back to the default when set to nil' do
    described_class.hard_stop_timeout = 2
    described_class.hard_stop_timeout = nil

    expect(described_class.hard_stop_timeout).to eq(5.0)
  end

  context 'with the environment variable set' do
    before(:each) { ENV[variable] = '0.25' }

    it 'reads it while the setting is unset' do
      expect(described_class.hard_stop_timeout).to eq(0.25)
    end

    it 'prefers the setting' do
      described_class.hard_stop_timeout = 3

      expect(described_class.hard_stop_timeout).to eq(3)
    end

    it 'reads it each time, so a change takes effect' do
      described_class.hard_stop_timeout
      ENV[variable] = '1'

      expect(described_class.hard_stop_timeout).to eq(1.0)
    end
  end

  %w[-1 soon inf].each do |value|
    it "raises naming the variable when it is #{value.inspect}" do
      ENV[variable] = value

      expect { described_class.hard_stop_timeout }
        .to raise_error(ArgumentError, /GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT.*#{Regexp.escape(value.inspect)}/)
    end
  end

  it 'ignores a blank variable' do
    ENV[variable] = ' '

    expect(described_class.hard_stop_timeout).to eq(5.0)
  end
end
