# frozen_string_literal: true

# The endpoints the Falcon spec drives: enqueueing sleep jobs, a /ping with no work behind it, and what GoodJob and
# the jobs report from inside the server process.
class DemoController < ApplicationController
  def enqueue
    count = Integer(params.fetch(:count, 1))
    seconds = Float(params.fetch(:seconds, 0.5))
    barrier = params.fetch(:barrier, 'false') == 'true'
    ActiveJob.perform_all_later(Array.new(count) { FalconSleepJob.new(seconds, barrier:) })

    head :accepted
  end

  # Lets the jobs enqueued with `barrier=true` finish.
  def release
    FalconSleepJob.release!
    head :accepted
  end

  def ping
    render plain: 'pong'
  end

  def stats
    render json: {
      pid: Process.pid,
      in_webserver: GoodJob.configuration.in_webserver?,
      # Defined only under `rails server`; under Falcon, GoodJob recognises the server by config.ru in the boot stack.
      rails_server: Rails.const_defined?(:Server),
      execution_mode: GoodJob.configuration.execution_mode,
      async_started: ActiveJob::Base.queue_adapter.async_started?,
      jobs: FalconSleepJob.stats,
    }
  end
end
