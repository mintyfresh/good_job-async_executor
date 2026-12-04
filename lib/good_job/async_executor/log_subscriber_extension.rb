# typed: true
# frozen_string_literal: true

module GoodJob
  module AsyncExecutor
    # Prepended to `GoodJob::LogSubscriber`, so the "started scheduler" line of a fiber pool shows its shape
    # (`queues=io max_fibers=500 reactors=5`) instead of `max_threads=500`.
    module LogSubscriberExtension
      #: (ActiveSupport::Notifications::Event) -> void
      def scheduler_create_pool(event)
        payload = event.payload
        return super unless payload[:reactors]

        info(tags: [payload[:process_id]]) do
          "GoodJob #{GoodJob::VERSION} started scheduler with queues=#{payload[:performer_name]} " \
            "max_fibers=#{payload[:max_threads]} reactors=#{payload[:reactors]}."
        end
      end
    end
  end
end
