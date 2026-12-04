# frozen_string_literal: true

require 'tmpdir'

# Runs `good_job start` against the dummy app in a subprocess, as a deployment would, and always reaps it.
#
# The subprocess runs in its own process group, so a supervisor's forked pools are signalled and reaped with it. The
# test jobs are loaded there too (see the dummy app's `test_jobs` initializer), and `JobLog` entries are printed to its
# output as `JOB_LOG` lines, since the spec cannot read the subprocess's memory.
class GoodJobCli
  DUMMY_ROOT = File.expand_path('../dummy', __dir__)
  # The spec's own Gemfile, so a gemfiles/ run starts the CLI on that GoodJob version.
  GEMFILE = File.expand_path(ENV.fetch('BUNDLE_GEMFILE', File.expand_path('../../Gemfile', __dir__)))
  JOB_LOG_LINE = /^JOB_LOG (?<kind>\S+) pid=(?<pid>\d+) thread=(?<thread>.*)$/

  # Starts `good_job start` with `args`, runs the block with it, and stops it however the block ends.
  def self.run(*args, env: {})
    cli = new(*args, env:)
    yield cli
  ensure
    cli&.stop
  end

  attr_reader :pid

  def initialize(*args, env: {})
    @dir = Dir.mktmpdir('good_job_cli')
    @log_path = File.join(@dir, 'output.log')
    env = {
      'BUNDLE_GEMFILE'                    => GEMFILE,
      'RAILS_ENV'                         => 'test',
      'GOOD_JOB_ASYNC_EXECUTOR_TEST_JOBS' => '1',
      'GOOD_JOB_SHUTDOWN_TIMEOUT'         => '5',
      **env,
    }
    @pid = Process.spawn(env, 'bundle', 'exec', 'good_job', 'start', *args,
                         chdir: DUMMY_ROOT, out: @log_path, err: %i[child out], pgroup: true)
  end

  def output
    File.exist?(@log_path) ? File.read(@log_path) : ''
  end

  # Waits until the output matches `pattern` at least `count` times, failing with the output if the process exits
  # first or the timeout passes.
  def wait_for_output(pattern, count: 1, timeout: 30)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until output.scan(pattern).size >= count
      raise "good_job exited before printing #{pattern.inspect}:\n#{output}" if exited?
      if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        raise "Timed out waiting for #{pattern.inspect}:\n#{output}"
      end

      sleep 0.05
    end
  end

  # The `JobLog` entries the subprocess printed: `{ kind:, pid:, thread: }`.
  def job_log(kind = nil)
    entries = output.each_line.filter_map do |line|
      match = JOB_LOG_LINE.match(line.chomp) or next
      { kind: match[:kind].to_sym, pid: Integer(match[:pid], 10), thread: match[:thread] }
    end
    kind ? entries.select { |entry| entry[:kind] == kind } : entries
  end

  # Sends TERM to the process group and waits up to `timeout` for the process to exit, then KILLs the group. Whatever
  # else is left in the group (a supervisor's forked pools) is killed too, so nothing outlives the example.
  def stop(timeout: 15)
    return unless @pid

    signal_group('TERM')
    unless exited_within?(timeout)
      signal_group('KILL')
      exited_within?(nil)
    end
    signal_group('KILL')
  ensure
    @pid = nil
    FileUtils.rm_rf(@dir)
  end

private

  def exited?
    return true if @status

    _, @status = Process.wait2(@pid, Process::WNOHANG)
    !@status.nil?
  rescue Errno::ECHILD
    true
  end

  # Waits up to `timeout` seconds (forever when nil) for the process to exit. True once it has.
  def exited_within?(timeout)
    deadline = timeout && (Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout)
    until exited?
      return false if deadline && Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.05
    end
    true
  end

  def signal_group(signal)
    Process.kill(signal, -@pid)
  rescue Errno::ESRCH, Errno::EPERM
    nil
  end
end
