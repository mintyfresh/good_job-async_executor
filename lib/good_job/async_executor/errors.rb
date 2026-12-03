# typed: true
# frozen_string_literal: true

module GoodJob
  module AsyncExecutor
    class Error < StandardError; end

    # Raised when the Rails isolation level is not :fiber, which fiber execution depends on.
    class IsolationError < Error; end
  end
end
