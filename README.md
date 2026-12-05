# GoodJob::AsyncExecutor

Runs chosen GoodJob queue groups as fibers on a few reactor threads, so I/O-bound jobs (HTTP calls, embeddings, slow
APIs) can run at hundreds of concurrent jobs without hundreds of threads. For Rails apps on GoodJob.

Requires:

- Ruby >= 3.3
- good_job >= 4.23, < 5 (4.20 to 4.22 lack APIs this gem uses)
- activesupport >= 8.1, < 8.2 (it relies on Rails internals that may change in any minor release)
- async >= 2
- PostgreSQL (GoodJob is Postgres-only)

## Why?

GoodJob runs each job on a thread, so concurrency costs threads. A job that mostly waits on the network holds a thread
(and its memory) the whole time. A fiber is much cheaper, and while it waits the reactor thread runs other fibers.

This gem lets a queue group opt in with a fiber count in GoodJob's queue string. Everything else about GoodJob
(polling, the notifier, retries, the dashboard, shutdown) is unchanged. Queue groups without a fiber suffix run on
threads as before.

## Installation

Add this line to your application's Gemfile:

```ruby
gem 'good_job-async_executor'
```

And then execute:

```bash
$ bundle
```

Set the isolation level to `:fiber`, and give a queue group a fiber count:

```ruby
# config/application.rb
config.active_support.isolation_level = :fiber
config.good_job.queues = 'default:5;io:500f'
```

Each job keeps its state (ActiveRecord leases, `ActiveSupport::CurrentAttributes`, GoodJob's own bookkeeping) in Rails'
isolated execution state. Under the default `:thread` isolation, fibers on one reactor thread would share it. So a
scheduler that runs fibers raises `GoodJob::AsyncExecutor::IsolationError` when it is created unless the level is
`:fiber`.

### Queue syntax

The count after the queue name is GoodJob's own syntax, extended:

| Queues             | Meaning                                                              |
|--------------------|----------------------------------------------------------------------|
| `io:5`             | 5 threads (unchanged)                                                |
| `io:500f`          | 500 fibers on one reactor thread                                     |
| `io:5x100f`        | 100 fibers on each of 5 reactor threads (500 in all)                 |
| `default:5;io:50f` | segments are independent: `default` on threads, `io` on fibers       |

```bash
$ GOOD_JOB_QUEUES='default:5;io:500f' bundle exec good_job start
$ bundle exec good_job start --queues='io:5x100f'
```

A count without a suffix is a thread count. An invalid count (`0f`, `0x10f`, `5x0f`, `f`, `io:abc`) raises
`ArgumentError` at boot. That includes thread-only apps: stock GoodJob silently read counts such as `io:abc` or
`io:5.5` with `to_i`, and this gem raises instead.

A fiber suffix is only accepted in the queue string. `GOOD_JOB_THREADS`, `GOOD_JOB_MAX_THREADS`, `--threads`,
`--max-threads` and `config.good_job.max_threads` raise `ArgumentError` when given one (`100f`, `5x100f`, in either
case), since GoodJob would read them with `to_i`.

**Without this gem loaded, GoodJob reads `io:500f` as 500 threads and `io:5x100f` as 5 threads.** Keep the gem in every
process that reads the queue string, or an app that deploys the setting before the gem will start hundreds of threads.

### Choosing `Mf` or `NxMf`

The reactors are plain threads, so the GVL still lets only one of them run Ruby at a time. Fibers help when jobs wait,
not when they compute.

- `Mf` (one reactor) is right for purely I/O-bound jobs that always yield. It is the cheapest option.
- `NxMf` (several reactors) contains the damage from CPU-heavy or non-yielding jobs. A job that holds its reactor
  stalls only that reactor's fibers, and the others keep going. It also lets more than one reactor handle the
  connection and parsing work that jobs do between waits.

Fibers are spread over reactors by free capacity, so `5x100f` behaves like one pool of 500.

## Database connections

Every fiber that queries takes an ActiveRecord connection lease for as long as its job runs (and for as long as any
sticky lease, such as `lease_connection`, lives). 500 fibers that query can need 500 connections. Size the
database's `max_connections` and the ActiveRecord pool for the number of jobs in flight, or run fewer fibers. GoodJob's
own warning about the pool being smaller than its thread count counts fibers as threads.

### Sizing database connections

Without this gem, a count in the queue string is read with `to_i`, so a sizing formula built that way reads `io:500f`
as 500 and `io:5x100f` as 5. These helpers read the queue string with the same parser that builds the schedulers (the
same default for a missing count, and the same `ArgumentError` for an invalid one):

```ruby
GoodJob::AsyncExecutor.worker_pools                 # => [#<data GoodJob::AsyncExecutor::WorkerPool queues=["default"], shape=...>, ...]
GoodJob::AsyncExecutor.worker_threads_count         # threads in thread pools
GoodJob::AsyncExecutor.worker_fibers_count          # fibers in fiber pools
GoodJob::AsyncExecutor.worker_reactor_threads_count # reactor threads running those fibers
GoodJob::AsyncExecutor.worker_concurrency           # threads + fibers: the most jobs in flight at once
```

Each takes an optional `GoodJob::Configuration` (default `GoodJob.configuration`). Each `WorkerPool` has `queues`
(the segment's queue names, stripped, without the ordering `+`; `*` and a leading `-` are kept as written), `shape` (a
`QueueShape`), `threads?`, `fibers?` and `concurrency`. For `'+latency:2;io,downloads:5x100f;*:3'`, the pools are
`["latency"]` (2 threads), `["io", "downloads"]` (500 fibers on 5 reactors) and `["*"]` (3 threads), so
`worker_concurrency` is 505.

They build nothing and do not touch the database, so they work in an ERB `database.yml`. `worker_concurrency` is the
number of ActiveRecord connection leases running jobs can need at once:

```erb
# config/database.yml
<%
  rails_max_threads = ENV.fetch('RAILS_MAX_THREADS', 5).to_i
  # +1 for GoodJob's LISTEN notifier, +2 for cron and its other executors.
  good_job_connections = GoodJob::AsyncExecutor.worker_concurrency + 1 + 2
  max_connections =
    case GoodJob.configuration.execution_mode
    when :inline then rails_max_threads
    when :external then GoodJob.cli? ? good_job_connections : rails_max_threads
    when :async, :async_server, :async_all then rails_max_threads + good_job_connections
    end
%>
production:
  adapter: postgresql
  database: app_production
  max_connections: <%= max_connections %>
```

- `database.yml` is read while the app boots, before the `good_job` command applies its own flags. It does not see
  `--queues`, `--threads` or `--max-threads`, and a segment without a count (including the default `*`) would be
  counted with the default thread count instead of the flag. Set them with `GOOD_JOB_QUEUES` and `GOOD_JOB_THREADS`,
  or `config.good_job.queues` and `config.good_job.threads`.
- `database.yml` is read when ActiveRecord loads, which can happen before `config/initializers/good_job.rb` runs. Put
  `config.good_job` queue and thread settings in `config/application.rb` or `config/environments/*`, or use the
  environment variables, so the helpers see them.
- Pipe-delimited subprocess pools (`'default:5|io:500f'`) are flattened, as GoodJob flattens them to run in one
  process, so the helpers count every pool. A subprocess forked by the supervisor inherits the supervisor's
  `GoodJob.configuration` and its `database.yml`, so this total covers each subprocess (each runs only its own pool).
  For one subprocess's number, pass its configuration: `worker_concurrency(GoodJob.configuration.subprocess_configs[i])`.
- The number is per process. Postgres's own `max_connections` has to cover it for every process: each subprocess,
  plus the web servers' pools.

With [active_record-async_connection_pool](#with-active_record-async_connection_pool) (`raw_pool: true`), this number
sizes the adapter pool (`max_connections`, whose default of 1024 is usually enough already), not the physical
connections. Those are bounded by `max_raw_connections`, which should follow how many jobs run statements at once
(see the sizing notes below), not the fiber count. Don't size `max_raw_connections` from `worker_concurrency`.

### With active_record-async_connection_pool

The better fit is
[active_record-async_connection_pool](https://github.com/mintyfresh/active_record-async_connection_pool), which lets
fibers share a small pool of physical connections. Enable `raw_pool` for the database:

```yaml
# config/database.yml
production:
  adapter: postgresql
  database: app_production
  raw_pool: true
  max_raw_connections: 11
```

With it, 500 fibers can share a handful of connections, and a fiber holds one only while it runs a statement or has a
transaction open. Use it with `lock_strategy = :skiplocked` (see below), so jobs hold no session in between.

Sizing notes:

- GoodJob's notifier keeps a `LISTEN` session open, which pins one raw connection for the life of the process. Set
  `max_raw_connections` to the number of connections your jobs need at once, plus 1.
- The first wave of new adapters loads ActiveRecord's type maps, which costs CPU on the reactor.
- Each new connection pays for SCRAM authentication on the reactor thread. For latency-sensitive starts, warm the pool
  (`min_connections` and `preconnect`) before the queue fills.

### Lock strategies

`:advisory` and `:hybrid` hold a session-level advisory lock for every in-flight job, so each job holds a database
connection for its whole run, which defeats the point of fibers. A fiber pool logs a warning at boot under either one:

```
GoodJob::Scheduler(queues=io max_fibers=500 reactors=1) runs jobs as fibers under the :hybrid lock strategy, whose
advisory locks hold a database connection for every in-flight job. Consider lock_strategy :skiplocked.
```

```ruby
config.good_job.lock_strategy = :skiplocked
```

## Shutdown and kill

On shutdown a fiber pool stops accepting jobs and lets running ones finish. A shutdown that gives up on them has two
phases, each with its own timeout:

1. `shutdown_timeout` (GoodJob's own setting): GoodJob waits this long for running jobs to finish, then kills the pool.
2. `hard_stop_timeout` (this gem's): the kill sends `Async::Stop` to the jobs still running (so they run their
   `ensure` blocks) and waits up to this long. Reactors still running after that are killed, and the database
   connections of their fibers are closed, so a killed job's advisory locks are released and its transactions roll
   back. Postgres sees the session end either way.

This is Resque's pair of timeouts: `shutdown_timeout` is `RESQUE_PRE_SHUTDOWN_TIMEOUT`, `hard_stop_timeout` is
`RESQUE_TERM_TIMEOUT`.

`hard_stop_timeout` defaults to 5 seconds. Set it in an initializer, or with `GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT`
(read when it is not set in code); it is read at each kill, and must be a number of seconds, 0 or more:

```ruby
GoodJob::AsyncExecutor.hard_stop_timeout = 10
```

The kill never hangs. When the capsule's `shutdown_timeout` is shorter than `hard_stop_timeout` (and not negative), the
second phase waits only `shutdown_timeout`. When it is negative (GoodJob's default of -1, "wait forever") or unset, the
second phase waits `hard_stop_timeout`.

- A stuck job can hold up shutdown for about `shutdown_timeout` + `hard_stop_timeout`, plus up to 0.5 seconds for each
  stuck reactor (they are killed one after another, each given that long to die). Keep `shutdown_timeout` +
  `hard_stop_timeout` below your platform's termination grace period (eg. Kubernetes' `terminationGracePeriodSeconds`,
  30 seconds by default).
- With the default `shutdown_timeout` of -1, `GoodJob.shutdown` waits for jobs forever and never kills, as on threads.
  Only a caller that passes a timeout (`GoodJob.shutdown(timeout: 0)`, `GoodJob.restart(timeout: 0)`) makes GoodJob
  kill, and then a stuck job gets `hard_stop_timeout` before its reactor is killed.
- After a hard kill under `:skiplocked` or `:hybrid`, the killed jobs come back only after the process has exited and
  about five minutes have passed. That is GoodJob's behaviour, and it is the same on threads.
- `GoodJob.restart(timeout: positive)` raises `ArgumentError` in every supported GoodJob version, with or without this
  gem (GoodJob passes `timeout: nil` to `Scheduler#restart`). Call `GoodJob.shutdown(timeout:)` and then
  `GoodJob.restart`.

## Development reloading

With `config.enable_reloading` on, GoodJob wraps each job in `Rails.application.reloader.wrap`, which would reload
from inside one fiber while others on its reactor thread are mid-job. Fiber pools take Rails' reload lock per reactor
instead: a reactor holds it while it has jobs running, and only the reactor reloads.

When code changes, each reactor stops starting jobs, drains the ones in flight, and then the reload runs and the
reactor resumes on the new code. The drain is bounded by `shutdown_timeout` (or `hard_stop_timeout` when that is
negative): after that long, jobs still running get `Async::Stop`, and after as long again the reactor is replaced (as
on kill).
Interrupted jobs are retried on the reloaded code: under `:skiplocked` and `:hybrid` a replaced reactor's jobs keep
their row claim (GoodJob releases it in an `ensure` that a killed fiber cannot finish), so the pool releases those
claims itself, with GoodJob's own release, once the reactor is gone. Each drain is instrumented as `reload_drain.good_job`.

- A job that never yields delays noticing the change: the reload check stats each watched file, and each stat waits
  for Ruby's lock behind the job holding the thread.
- Limitation: child fibers a job spawns do not inherit the flag that marks the reloader as active, so a
  `reloader.wrap` or an Active Job `execute` inside one can start a reload while other jobs run. Development only.

In production (`enable_reloading` off) the reload lock is never touched.

## Modes

- `:external` (the `good_job` CLI), including pipe-delimited pools, which are flattened as GoodJob flattens them
  in-process.
- `:async` and `:async_server`: under Falcon the web server is detected when Rails boots during `config.ru` loading. In
  any other setup (a different server, a rake task, a console) use `:async_all`.
- `:inline` runs jobs in the calling process and ignores the suffix.
- Forking servers (Puma cluster mode with `preload_app!`): a fiber pool keeps working in a forked child, as GoodJob's
  thread pools do. A pool running at the fork still counts as running there and starts fresh reactors on first use,
  leaving behind the parent's queued jobs and whatever its reactor threads held; one shut down, or shutting down, at
  the fork counts as shut down. Shutting a pool down or restarting it in the child never waits on the parent's
  reactors. GoodJob's own advice to shut it down before forking still applies: its notifier and poller do not survive
  a fork.

## Notifications and stats

The "started scheduler" log line and the scheduler's name show the shape:

```
GoodJob 4.24.1 started scheduler with queues=io max_fibers=500 reactors=5.
```

`GoodJob::Scheduler#stats` keeps GoodJob's keys, with `max_threads` (and so `active_threads` and `available_threads`)
counting fibers as `N * M`, so the dashboard and process records keep working. A fiber pool adds `reactors` and
`fibers_per_reactor`:

```ruby
GoodJob::Scheduler.instances.map(&:stats)
# => [{ name: "GoodJob::Scheduler(queues=io max_fibers=500 reactors=5)", queues: "io", max_threads: 500,
#       active_threads: 12, available_threads: 488, reactors: 5, fibers_per_reactor: 100, ... }]
```

Instrumented with `ActiveSupport::Notifications`:

| Name                             | Payload                                          | When                         |
|----------------------------------|--------------------------------------------------|------------------------------|
| `scheduler_create_pool.good_job` | GoodJob's, plus `reactors`, `fibers_per_reactor` | A fiber pool is created      |
| `reload_drain.good_job`          | `reactor`                                        | A reactor drains (a block)   |

## Limitations

- A reactor whose own loop fails (eg. a `FiberError` at very high fiber counts) is reported to
  `GoodJob.on_thread_error`, with a `GoodJob::AsyncExecutor::Error` saying it was replaced, and a fresh reactor takes
  its place. Jobs queued on it but not started are dropped, and picked up again by GoodJob's polling.
- CPU-bound jobs, and C extensions that block the thread without yielding (`mysql2`, and others), stall the whole
  reactor, since fibers only switch when a job waits. Keep them on thread queues, or use `NxMf` to contain them.
- Rails per-request state (such as `ActiveSupport::CurrentAttributes`) is not propagated to the child fibers a job
  spawns.

## Development

```bash
$ mise install                # Ruby, plus the PostgreSQL client
$ docker compose up -d --wait # PostgreSQL (port 5436)
$ bin/rspec
$ bin/rubocop
```

The specs run against a dummy Rails application in `spec/dummy`. The server is selected with `DATABASE_HOST`,
`DATABASE_PORT`, `DATABASE_USERNAME`, `DATABASE_PASSWORD` and `DATABASE` (and `DATABASE_POOL` for the adapter pool),
which default to the Docker server above:

```bash
$ DATABASE_HOST=127.0.0.1 DATABASE_PORT=5436 DATABASE_USERNAME=good_job_async_executor \
    DATABASE_PASSWORD=good_job_async_executor DATABASE=good_job_async_executor_test bin/rspec
```

`bin/rspec spec/falcon` runs the gem under a real Falcon server, enqueuing 100 sleeping jobs that run in-process as
fibers while `/ping` latency stays low.

Run the suite against each GoodJob the gemspec allows with `BUNDLE_GEMFILE`:

```bash
$ BUNDLE_GEMFILE=gemfiles/good_job_4_23.gemfile bin/rspec
$ BUNDLE_GEMFILE=gemfiles/good_job_latest.gemfile bin/rspec
```

The examples for `active_record-async_connection_pool` run when a checkout of it sits beside this one
(`../active_record-async_connection_pool`), and are skipped otherwise.

## License

The gem is available as open source under the terms of the [MIT License](https://opensource.org/licenses/MIT).
