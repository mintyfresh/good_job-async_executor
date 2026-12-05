# frozen_string_literal: true

require 'spec_helper'
require 'json'
require_relative '../support/falcon_server'

module FalconAsyncServer
  JOBS = 100
  JOB_SECONDS = 0.1
  # How long all the jobs are held running, so /ping is timed against a fully loaded reactor.
  HOLD_SECONDS = 1.0
  PING_P95_LIMIT = 0.1
  PING_INTERVAL = 0.01
  POLL_INTERVAL = 0.02
  # Generous: these bound only a hang, and no assertion depends on how fast the runner is.
  RUNNING_TIMEOUT = 30
  JOBS_TIMEOUT = 30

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

  # Enqueues jobs that block on a barrier, waits until every one is running at once, holds them there while timing a
  # stream of /ping requests, then releases them and waits for the server to report them all performed.
  class Burst
    # /_stats while the jobs were held at the barrier, and after they were released and finished.
    attr_reader :held
    attr_reader :stats
    attr_reader :pings

    def initialize(server)
      @server = server
    end

    def run
      client = Client.new(@server)
      stop = Thread::Queue.new
      pinger = Thread.new { ping_until(stop) }
      client.post("/enqueue?count=#{JOBS}&seconds=#{JOB_SECONDS}&barrier=true")
      wait_for(RUNNING_TIMEOUT) { (@held = client.stats).dig('jobs', 'running') >= JOBS }
      sleep HOLD_SECONDS
      client.post('/release')
      wait_for(JOBS_TIMEOUT) { (@stats = client.stats).dig('jobs', 'performed') >= JOBS }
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
      format('%<jobs>d jobs, %<running>d running at once, ping p95 %<p95>.1fms (n=%<n>d)',
             jobs: stats.dig('jobs', 'performed'), running: stats.dig('jobs', 'peak_running'), p95: ping_p95 * 1000,
             n: pings.size)
    end

  private

    def wait_for(timeout)
      deadline = now + timeout
      sleep POLL_INTERVAL until yield || now > deadline
    end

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

  it 'runs all the jobs at the same time, however fast the runner is', :aggregate_failures do
    expect(burst.held.dig('jobs', 'running')).to eq(FalconAsyncServer::JOBS)
    expect(burst.stats.dig('jobs', 'peak_running')).to eq(FalconAsyncServer::JOBS)
  end

  it 'keeps answering /ping quickly while all the jobs are running', :aggregate_failures do
    expect(burst.pings.size).to be >= 10
    expect(burst.ping_p95).to be < FalconAsyncServer::PING_P95_LIMIT
  end
end
