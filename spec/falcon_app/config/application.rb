# frozen_string_literal: true

require_relative 'boot'

require 'rails'
require 'active_record/railtie'
require 'active_job/railtie'
require 'action_controller/railtie'

require 'good_job/async_executor'

module FalconApp
  class Application < Rails::Application
    config.load_defaults Rails::VERSION::STRING.to_f

    config.api_only = true
    config.eager_load = true
    config.enable_reloading = false
    config.secret_key_base = 'falcon-integration-app'

    # Falcon runs each request in its own fiber, and the executor runs each job in one.
    config.active_support.isolation_level = :fiber

    config.logger = ActiveSupport::Logger.new($stderr)
    config.log_level = :warn

    # GoodJob runs in this process only when it recognises the web server, and runs the io queue as 100 fibers on
    # one reactor thread.
    config.active_job.queue_adapter = :good_job
    config.good_job.execution_mode = :async_server
    config.good_job.queues = 'io:100f'
    config.good_job.enable_cron = false
    config.good_job.poll_interval = 1
    config.good_job.shutdown_timeout = 5
  end
end
