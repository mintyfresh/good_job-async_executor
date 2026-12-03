# frozen_string_literal: true

require_relative 'boot'

require 'rails'
require 'active_model/railtie'
require 'active_job/railtie'
require 'active_record/railtie'

Bundler.require(*Rails.groups)

require 'good_job/async_executor'

module Dummy
  class Application < Rails::Application
    config.load_defaults Rails::VERSION::STRING.to_f

    config.autoload_lib(ignore: %w[assets tasks])

    # Fiber execution needs per-fiber (not per-thread) ActiveRecord state.
    config.active_support.isolation_level = :fiber

    config.active_job.queue_adapter = :good_job
  end
end
