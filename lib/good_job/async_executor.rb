# typed: true
# frozen_string_literal: true

require 'good_job'
require 'good_job/async_executor/version'
require 'good_job/async_executor/errors'
require 'good_job/async_executor/queue_shape'
require 'good_job/async_executor/reactor'
require 'good_job/async_executor/executor'

module GoodJob
  # Runs chosen GoodJob queue groups as fibers on reactor threads.
  module AsyncExecutor
  end
end
