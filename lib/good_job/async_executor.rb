# typed: true
# frozen_string_literal: true

require 'good_job'
require 'good_job/async_executor/version'
require 'good_job/async_executor/errors'
require 'good_job/async_executor/queue_shape'

module GoodJob
  # Runs chosen GoodJob queue groups as fibers on reactor threads.
  module AsyncExecutor
  end
end
