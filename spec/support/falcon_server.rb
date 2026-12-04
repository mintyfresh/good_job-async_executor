# frozen_string_literal: true

require 'fileutils'
require 'net/http'
require 'rbconfig'
require 'socket'

# Runs spec/falcon_app under a real Falcon server in a subprocess, configured by its falcon.rb: one server process,
# so its in-process GoodJob capsule runs every job the specs enqueue. Its output goes to tmp/falcon_server.log.
class FalconServer
  APP_ROOT = File.expand_path('../falcon_app', __dir__)
  LOG_PATH = File.expand_path('../../tmp/falcon_server.log', __dir__)
  BOOT_TIMEOUT = 60
  STOP_TIMEOUT = 10
  # The spec's own Gemfile, so a gemfiles/ run boots the server on that GoodJob version.
  GEMFILE = File.expand_path(ENV.fetch('BUNDLE_GEMFILE', File.expand_path('../../Gemfile', __dir__)))

  attr_reader :port
  attr_reader :log_path

  # env: extra environment for the app; log_path: where the server's output goes.
  def initialize(env: {}, log_path: LOG_PATH)
    @env = env
    @log_path = log_path
  end

  def start
    @port = free_port
    FileUtils.mkdir_p(File.dirname(log_path))
    @pid = Process.spawn(environment, *command, chdir: APP_ROOT, in: File::NULL, %i[out err] => [log_path, 'w'],
                                                pgroup: true)
    wait_until_ready
    self
  rescue StandardError
    stop
    raise
  end

  # Stops the whole process group (falcon host forks its server process), killing it if it outlives STOP_TIMEOUT.
  def stop
    return unless @pid

    signal('TERM')
    deadline = monotonic + STOP_TIMEOUT
    sleep 0.05 until (reaped = reap) || monotonic > deadline
    signal('KILL')
    Process.waitpid(@pid) unless reaped
  rescue Errno::ECHILD
    nil
  ensure
    @pid = nil
  end

  def url(path = '')
    "http://127.0.0.1:#{port}#{path}"
  end

  def log_tail(lines = 60)
    return '' unless File.exist?(log_path)

    File.readlines(log_path).last(lines).join
  end

private

  def command
    [RbConfig.ruby, '-rbundler/setup', Gem.bin_path('falcon', 'falcon'), 'host', 'falcon.rb']
  end

  def environment
    { 'RAILS_ENV' => 'test', 'BUNDLE_GEMFILE' => GEMFILE, 'FALCON_URL' => url, **@env }
  end

  def wait_until_ready
    deadline = monotonic + BOOT_TIMEOUT
    loop do
      raise "Falcon exited during boot:\n#{log_tail}" if reap
      return if ready?
      raise "Falcon did not answer within #{BOOT_TIMEOUT}s:\n#{log_tail}" if monotonic > deadline

      sleep 0.1
    end
  end

  def ready?
    Net::HTTP.get_response(URI(url('/_stats'))).is_a?(Net::HTTPOK)
  rescue SystemCallError, IOError, Net::ReadTimeout, Net::OpenTimeout
    false
  end

  def reap
    Process.waitpid(@pid, Process::WNOHANG)
  end

  def signal(name)
    Process.kill(name, -@pid)
  rescue Errno::ESRCH
    nil
  end

  def free_port
    server = TCPServer.new('127.0.0.1', 0)
    server.addr[1]
  ensure
    server&.close
  end

  def monotonic
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end
end
