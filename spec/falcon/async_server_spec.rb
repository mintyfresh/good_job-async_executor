# frozen_string_literal: true

require 'spec_helper'
require 'json'
require_relative '../support/falcon_server'

module FalconAsyncServer
  JOBS = 100
  JOB_SECONDS = 0.5
  WALL_LIMIT = 2.0
  PING_P95_LIMIT = 0.1
  PING_INTERVAL = 0.01
  POLL_INTERVAL = 0.02
  JOBS_TIMEOUT = 15

  # Requests on one keep-alive connection, so each times the server's answer rather than a TCP handshake.
  class Client
    def initialize(server)
      @http = Net::HTTP.start('127.0.0.1', server.port, read_timeout: 5)
    end

    def get(path)
      @http.request(Net::HTTP::Get.new(path))
    end

    def post(path)
      @http.request(Net::HTTP::Post.new(path))
    end

    def stats
      JSON.parse(get('/_stats').body)
    end

    def close
      @http.finish if @http.started?
    end
  end

  # Enqueues the jobs while timing a stream of /ping requests, and waits for the server to report them all performed.
  class Burst
    attr_reader :wall
    attr_reader :stats
    attr_reader :pings

    def initialize(server)
      @server = server
    end

    def run
      client = Client.new(@server)
      stop = Thread::Queue.new
      pinger = Thread.new { ping_until(stop) }
      started = now
      client.post("/enqueue?count=#{JOBS}&seconds=#{JOB_SECONDS}")
      sleep POLL_INTERVAL until (@stats = client.stats).dig('jobs', 'performed') >= JOBS || now - started > JOBS_TIMEOUT
      @wall = now - started
      stop.close
      @pings = pinger.value.sort
      self
    ensure
      client&.close
    end

    def ping_p95
      pings[((pings.size - 1) * 0.95).ceil]
    end

    def summary
      format('%<jobs>d jobs in %<wall>.3fs, ping p95 %<p95>.1fms (n=%<n>d)',
             jobs: stats.dig('jobs', 'performed'), wall:, p95: ping_p95 * 1000, n: pings.size)
    end

  private

    def ping_until(stop)
      client = Client.new(@server)
      pings = []
      until stop.closed?
        started = now
        client.get('/ping')
        pings << (now - started)
        sleep PING_INTERVAL
      end
      pings
    ensure
      client&.close
    end

    def now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end

# GoodJob's :async_server mode under a real Falcon server: spec/falcon_app runs the io queue as "io:100f", so the jobs
# it enqueues run in the server process as 100 fibers on one reactor thread, beside Falcon's own reactor. A stream of
# /ping requests, sent one after another while the jobs run, shows whether the server keeps answering.
# Excluded from the default run; run with `bin/rspec spec/falcon`.
RSpec.describe 'GoodJob :async_server under Falcon', :falcon do # rubocop:disable RSpec/DescribeClass
  # One server boot and one burst of jobs, which every example below inspects.
  # rubocop:disable RSpec/BeforeAfterAll, RSpec/InstanceVariable
  before(:all) do
    @server = FalconServer.new.start
    client = FalconAsyncServer::Client.new(@server)
    @boot_stats = client.stats
    client.close
    @burst = FalconAsyncServer::Burst.new(@server).run
    RSpec.configuration.reporter.message(@burst.summary)
  end

  after(:all) { @server&.stop }

  after(:each) do |example|
    warn "Falcon server log (#{FalconServer::LOG_PATH}):\n#{@server&.log_tail}" if example.exception
  end

  let(:boot_stats) { @boot_stats }
  let(:burst) { @burst }
  # rubocop:enable RSpec/BeforeAfterAll, RSpec/InstanceVariable

  it 'is recognised by GoodJob as a web server, so :async_server starts its capsule' do
    expect(boot_stats).to include('in_webserver' => true, 'rails_server' => false,
                                  'execution_mode' => 'async_server', 'async_started' => true)
  end

  it 'runs every job in the server process, as fibers on the reactor thread' do
    expect(burst.stats.fetch('jobs')).to include(
      'performed'    => FalconAsyncServer::JOBS,
      'pids'         => [boot_stats.fetch('pid')],
      'threads'      => ['GoodJob::Scheduler(queues=io max_fibers=100 reactors=1)-reactor-0'],
      'non_blocking' => [true]
    )
  end

  it 'runs the jobs concurrently, finishing in under 2s', :aggregate_failures do
    expect(burst.wall).to be < FalconAsyncServer::WALL_LIMIT
    expect(burst.stats.dig('jobs', 'peak_running')).to be > FalconAsyncServer::JOBS / 2
  end

  it 'keeps answering /ping quickly while the jobs run', :aggregate_failures do
    expect(burst.pings.size).to be >= 10
    expect(burst.ping_p95).to be < FalconAsyncServer::PING_P95_LIMIT
  end
end
