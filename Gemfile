# frozen_string_literal: true

source 'https://rubygems.org'

# Specify your gem's dependencies in good_job-async_executor.gemspec.
gemspec

gem 'factory_bot_rails'
gem 'faker'
gem 'irb'
gem 'pg'
gem 'rails', '>= 8'
gem 'rake', '>= 13.0'
gem 'rspec-rails', require: false
gem 'rubocop', require: false
gem 'rubocop-factory_bot', require: false
gem 'rubocop-performance', require: false
gem 'rubocop-rails', require: false
gem 'rubocop-rspec', require: false
gem 'rubocop-rspec_rails', require: false
gem 'tapioca', require: false

# The recommended companion gem. Unpublished for now, so it is used from a sibling checkout when there is one; its
# examples skip without it.
group :test do
  # spec/falcon runs spec/falcon_app under a real Falcon server, and drives it with async-http.
  gem 'async-http'
  gem 'falcon'

  pool_gem_path = File.expand_path('../active_record-async_connection_pool', __dir__)
  gem 'active_record-async_connection_pool', path: pool_gem_path if File.directory?(pool_gem_path)
end
