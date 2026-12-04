# frozen_string_literal: true

require 'falcon/environment/rack'

# One server process, so its in-process GoodJob capsule runs every job the specs enqueue. FALCON_URL comes from the
# spec harness.
service 'falcon_app' do
  include Falcon::Environment::Rack

  url ENV.fetch('FALCON_URL', 'http://127.0.0.1:9292')
  count 1

  # Serves HTTP on the URL directly, not behind falcon's virtual-host proxy.
  endpoint { Async::HTTP::Endpoint.parse(url).with(**endpoint_options) }

  # A crash fails the specs instead of being hidden by a restart.
  container_options { super().merge(restart: false) }
end
