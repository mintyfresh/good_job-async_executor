# frozen_string_literal: true

require_relative 'lib/good_job/async_executor/version'

Gem::Specification.new do |spec|
  spec.name        = 'good_job-async_executor'
  spec.version     = GoodJob::AsyncExecutor::VERSION
  spec.authors     = ['Minty Fresh']
  spec.email       = ['7896757+mintyfresh@users.noreply.github.com']
  spec.homepage    = 'https://github.com/mintyfresh/good_job-async_executor'
  spec.summary     = 'Runs chosen GoodJob queue groups as fibers on reactor threads'
  spec.description = 'Lets GoodJob run selected queue groups as many fibers on a few reactor threads, ' \
                     'so IO-bound jobs can run at high concurrency.'
  spec.license     = 'MIT'

  spec.required_ruby_version = '>= 3.3'

  spec.metadata['homepage_uri'] = spec.homepage
  spec.metadata['source_code_uri'] = spec.homepage
  spec.metadata['rubygems_mfa_required'] = 'true'

  spec.files = Dir.chdir(File.expand_path(__dir__)) do
    Dir['lib/**/*', 'MIT-LICENSE', 'Rakefile', 'README.md']
  end

  # Relies on Rails internals marked :nodoc: (IsolatedExecutionState, the reloader's active_key, ShareLock#raw_state).
  spec.add_dependency 'activesupport', '>= 8.1', '< 8.2'
  spec.add_dependency 'async', '>= 2'
  # 4.23 added the instance registry (`register_instance`) that the fiber scheduler's `create_executor` calls.
  spec.add_dependency 'good_job', '>= 4.23', '< 5'
end
