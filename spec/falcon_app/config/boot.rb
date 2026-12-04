# frozen_string_literal: true

# The spec harness passes the Gemfile it runs under, so the app boots against the same GoodJob version.
ENV['BUNDLE_GEMFILE'] ||= File.expand_path('../../../Gemfile', __dir__)

require 'bundler/setup'
$LOAD_PATH.unshift File.expand_path('../../../lib', __dir__)
