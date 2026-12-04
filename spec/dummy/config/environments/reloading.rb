# frozen_string_literal: true

# Development-style code reloading, for spec/integration/reloading_spec.rb, which runs its examples in a process of
# their own in this environment, against the test database.
Rails.application.configure do
  config.enable_reloading = true
  config.eager_load = false
  config.active_support.deprecation = :stderr
  # Development and test use tmp/local_secret.txt; any other environment needs one set.
  config.secret_key_base = 'good_job_async_executor_reloading'

  # The spec writes its reloadable job class here and rewrites it, so nothing in the repository changes.
  reloadable = ENV.fetch('GOOD_JOB_ASYNC_EXECUTOR_RELOADABLE_DIR', nil)
  config.autoload_paths << reloadable if reloadable
end
