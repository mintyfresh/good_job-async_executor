# typed: true
# frozen_string_literal: true

require 'good_job'
require 'good_job/async_executor/version'
require 'good_job/async_executor/errors'
require 'good_job/async_executor/hard_stop'
require 'good_job/async_executor/queue_shape'
require 'good_job/async_executor/queue_segment'
require 'good_job/async_executor/worker_pool'
require 'good_job/async_executor/reactor'
require 'good_job/async_executor/reload_gate'
require 'good_job/async_executor/claim_release'
require 'good_job/async_executor/executor'
require 'good_job/async_executor/connection_cleanup'
require 'good_job/async_executor/configuration_extension'
require 'good_job/async_executor/log_subscriber_extension'
require 'good_job/async_executor/multi_scheduler_extension'
require 'good_job/async_executor/scheduler_extension'

module GoodJob
  # Runs chosen GoodJob queue groups as fibers on reactor threads.
  module AsyncExecutor
  end
end

GoodJob::Configuration.prepend(GoodJob::AsyncExecutor::ConfigurationExtension)
GoodJob::MultiScheduler.singleton_class.prepend(GoodJob::AsyncExecutor::MultiSchedulerExtension)
GoodJob::Scheduler.prepend(GoodJob::AsyncExecutor::SchedulerExtension)
GoodJob::LogSubscriber.prepend(GoodJob::AsyncExecutor::LogSubscriberExtension)
