# frozen_string_literal: true

# The CLI specs run `good_job start` against this app (see spec/support/good_job_cli.rb), so it needs the test jobs.
if ENV['GOOD_JOB_ASYNC_EXECUTOR_TEST_JOBS']
  Rails.application.config.after_initialize { require File.expand_path('../../../support/jobs', __dir__) }
end
