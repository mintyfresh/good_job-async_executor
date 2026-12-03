# frozen_string_literal: true

require 'concurrent'
require 'good_job/async_executor/reactor'

RSpec.describe GoodJob::AsyncExecutor::Reactor do
  subject(:reactor) { described_class.new(name: 'reactor-spec', size: 1, on_error: -> (error) { raise error }) }

  after :each do
    reactor.stop_tasks
    raise 'Reactor did not exit' unless reactor.join(5)
  end

  describe 'stop_tasks after stop, with a task queued' do
    it 'releases the queued task slot without counting the stop marker', :aggregate_failures do
      started = Concurrent::Event.new
      ran = Concurrent::AtomicBoolean.new
      reactor.enqueue(-> { started.set && sleep(10) }, [])
      reactor.enqueue(-> { ran.make_true }, [])
      expect(started.wait(1)).to be(true)

      reactor.stop
      reactor.stop_tasks

      expect(reactor.join(1)).to be_a(Thread)
      expect(reactor.free_slots).to eq(1)
      expect(ran).to be_false
    end
  end
end
