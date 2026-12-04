# good_job-async_executor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A gem that lets GoodJob run chosen queue groups as fibers on pools of reactor threads (`queues:Mf`,
`queues:NxMf`), with every GoodJob mode and feature intact.

**Architecture:** A prepend on `GoodJob::MultiScheduler.from_configuration` parses a fiber suffix per queue segment.
A prepend on `GoodJob::Scheduler#create_executor` swaps in `GoodJob::AsyncExecutor::Executor`, a duck-typed
`Concurrent::ThreadPoolExecutor` that runs each posted task as an Async task on N reactor threads with M slots each.
A GoodJob-specific layer adds the isolation guard, lock-strategy warning, the connection cleanup on kill and the
development reload gate.

**Tech Stack:** Ruby >= 3.3, good_job `>= 4.23, < 5`, async >= 2, activesupport >= 8.1, concurrent-ruby (via
good_job), PostgreSQL 18, RSpec, RuboCop, Tapioca inline RBS, falcon (test), active_record-async_connection_pool
(test).

**Spec:** `docs/superpowers/specs/2026-12-03-good_job-async_executor-design.md`

## Global Constraints

- Gem `good_job-async_executor`, namespace `GoodJob::AsyncExecutor`.
- `required_ruby_version >= 3.3`.
- Runtime dependencies: `good_job` (`>= 4.23, < 5`), `async` (`>= 2`), `activesupport` (`>= 8.1`). No runtime
  dependency on `active_record-async_connection_pool` or `falcon`.
- Queue segment counts:
  - `N` stays threads.
  - `Mf` is 1 reactor with M fibers.
  - `NxMf` is N reactors with M fibers each.
  - Any other count raises `ArgumentError` at boot, naming the segment.
- A fiber suffix in `GOOD_JOB_THREADS`, `--max-threads` or `config.good_job.max_threads` raises `ArgumentError`.
- Fiber pools raise `GoodJob::AsyncExecutor::IsolationError` at boot unless
  `ActiveSupport::IsolatedExecutionState.isolation_level == :fiber`.
- Fiber pools under the `:advisory` or `:hybrid` lock strategy log one warning per scheduler recommending
  `:skiplocked`.
- Kill and drain escalation wait for `GoodJob.configuration.shutdown_timeout`. A negative or nil timeout means
  "wait forever", matching GoodJob. Escalation never leaves a database session held by a killed fiber.
- Scheduler `stats` keep GoodJob's keys, with `max_threads` = N x M, and add `reactors:` and `fibers_per_reactor:`.
  The name reads `GoodJob::Scheduler(queues=<q> max_fibers=<N*M> reactors=<N>)`.
- Layout, `.rubocop.yml`, `bin/`, CI and gemspec metadata follow `~/Projects/active_record-async_connection_pool`.
  System tools come from `.mise.toml`. The test Postgres runs in Docker on `127.0.0.1:5436`. Never touch other servers
  (5432-5435, 3307).
- Commit messages: one line, at most 50 characters, no trailers (user's global rule).
- Background waits use a PID or a sentinel line in a log, never `until ! pgrep -f` (it matches itself). Leave no
  processes running.

## Review Focus

1. A job that raises a non-StandardError, or `Async::Stop` delivered to a job between `post` and run, must not leak
   a slot. `ready_worker_count` must return to full. Test in Task 2.
2. `post` called from inside a job fiber (GoodJob's `task_observer` calls `create_task` from the finishing job) must
   not deadlock or exceed the limit. Test in Task 2.
3. Shutdown while tasks are queued but not started: queued tasks are dropped as GoodJob's thread pool drops them
   (`fallback_policy: :discard`), and their jobs stay pickable. Test in Task 3.
4. `GoodJob.restart` (scheduler restart in-process) after a kill escalation: the new executor works, and no killed
   fiber's advisory lock survives. Test in Task 4.
5. Mixed process: thread segment and fiber segment side by side. The thread segment's jobs never run on a reactor
   thread, and fiber jobs never run on Concurrent's pool threads. Test in Task 5.

---

### Task 1: Repo, skeleton, test app and the queue-shape parser

**Files:**
- Create:
  - the gem skeleton mirroring `~/Projects/active_record-async_connection_pool`: gemspec, `Gemfile`, `.rubocop.yml`,
    `.rspec`, `bin/*`, `Rakefile`, `MIT-LICENSE`, `.gitignore` (incl. `tmp/`, `.superpowers/`, `Gemfile.lock`),
    `.mise.toml` (ruby 4.0.10, postgres 18), `docker-compose.yml` (postgres:18 on 127.0.0.1:5436, user/password/db
    `good_job_async_executor` / `good_job_async_executor` / `good_job_async_executor_test`), and
    `.github/workflows/ci.yml` (rubocop on 4.0.10; rspec on 3.3/3.4/4.0 with a PG service);
  - a minimal Rails app at `spec/dummy` with GoodJob installed. It has the GoodJob migrations, `database.yml` honouring
    `DATABASE_HOST/PORT/USERNAME/PASSWORD/DATABASE`, and `config.active_support.isolation_level = :fiber`.
- Create: `lib/good_job/async_executor.rb`, `lib/good_job/async_executor/version.rb`,
  `lib/good_job/async_executor/errors.rb`, `lib/good_job/async_executor/queue_shape.rb`
- Test: `spec/good_job/async_executor/queue_shape_spec.rb`

**Interfaces:**
- Produces:
  - `GoodJob::AsyncExecutor::Error < StandardError` and `IsolationError < Error`
  - `QueueShape = Data.define(:threads, :reactors, :fibers_per_reactor)`, with `#fibers? -> bool` and
    `#max_concurrency -> Integer` (threads, or reactors x fibers_per_reactor)
  - `QueueShape.parse(count_string, default_threads:) -> QueueShape`:
    - `nil` or `""` gives `threads: default_threads`;
    - `"5"` gives threads 5;
    - `"500f"` gives reactors 1 and fibers 500;
    - `"5x100f"` gives reactors 5 and fibers 100;
    - anything else, or zero, raises `ArgumentError` naming the input.
  - `QueueShape.reject_fiber_suffix!(value, setting:)` raises `ArgumentError` naming the setting when the value matches
    a fiber suffix.

- [ ] **Step 1:** `git init -b main`, commit the existing docs: `git commit -m "Add design and implementation plan"`.
  Create branch `initial-implementation`.
- [ ] **Step 2: Write the failing specs.**
  - Each example in Interfaces is its own example.
  - `"5x"`, `"x5f"`, `"0f"`, `"5x0f"`, `"f"`, `"-1"` and `"5f5"` each raise `ArgumentError` whose message includes
    the input.
  - `reject_fiber_suffix!("100f", setting: "GOOD_JOB_THREADS")` raises, with the setting name in the message.
  - `reject_fiber_suffix!("100", ...)` returns nil.
- [ ] **Step 3: Run** `mise exec -- bin/rspec spec/good_job/async_executor/queue_shape_spec.rb`. Expected: FAIL.
- [ ] **Step 4: Implement** the skeleton and `QueueShape`.
- [ ] **Step 5: Run** that spec, `mise exec -- bin/rubocop`, and the dummy app boot check
  (`docker compose up -d --wait`, then `bin/rspec` with the DATABASE_* env). Expected: PASS and clean.
- [ ] **Step 6: Commit** `git commit -m "Add skeleton and queue shape parser"`

### Task 2: The executor: reactors, slots, post and stats

**Files:**
- Create: `lib/good_job/async_executor/executor.rb`, `lib/good_job/async_executor/reactor.rb`
- Test: `spec/good_job/async_executor/executor_spec.rb` (no database)

**Interfaces:**
- Consumes: `QueueShape`
- Produces:
  - `Executor.new(shape:, name:)`, with methods:
    - `post(*args) { |*args| } -> bool`: false once shutting down; thread-safe and fiber-safe;
    - `ready_worker_count -> Integer`;
    - `running?`, `shuttingdown?`, `shutdown?`;
    - `shutdown`, `kill`, `wait_for_termination(timeout = nil) -> bool` (Task 3 completes the last two);
    - `stats_extras -> { reactors:, fibers_per_reactor: }`.
  - `Reactor` (internal): one thread running `Sync`, a hard limit of `fibers_per_reactor` concurrent tasks, plus
    `free_slots -> Integer` and `enqueue(task)`.

- [ ] **Step 1: Write failing specs.**
  - **Slot counting:** with shape `2x3f`, posting 6 blocking tasks makes `ready_worker_count` reach 0. A 7th waits
    until a slot frees, then runs.
  - **Real concurrency:** 50 tasks that `sleep 0.2` on `50f` finish in under 0.6s.
  - **Spread across reactors:** on `5x10f`, 50 sleeping tasks run on exactly 5 distinct reactor threads.
  - **Wrappers work:** `Concurrent::Future.new(executor: ex) { 42 }.execute.value(1) == 42`, and a
    `Concurrent::ScheduledTask` with delay 0.05 and this executor runs once.
  - **Errors don't break slots** (Review Focus 1): a task raising `StandardError` and one raising `Exception` both
    leave `ready_worker_count` back at full, and the reactor keeps serving.
  - **Posting from inside a task** (Review Focus 2): a task that `post`s another task from inside its own fiber, 100
    times in a chain, finishes, and the limit is never exceeded.
  - **Many posting threads:** `post` from 10 threads at once runs every task exactly once.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.**
  - One `Thread::Queue` per reactor.
  - `post` picks the reactor with the most free slots (`free_slots` minus queued) under a mutex.
  - A reactor runs each task in `task.async`, guarded by an `Async::Semaphore` of size M.
  - `ready_worker_count` is the sum of free slots minus queued.
  - Threads are named `"#{name}-reactor-#{i}"`.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** `git commit -m "Add Async-backed executor"`

### Task 3: Shutdown, kill escalation and the abandon hook

**Files:**
- Modify: `executor.rb`, `reactor.rb`
- Test: `spec/good_job/async_executor/executor_shutdown_spec.rb`

**Interfaces:**
- Produces:
  - `Executor.new(shape:, name:, kill_timeout: -> { Float }, on_abandon: ->(fibers) {})`.
    - `kill_timeout` is read at kill time; nil or negative means wait forever.
    - `on_abandon` is called once per killed reactor, from the killing thread, with the `Fiber` objects that were
      still running, before the executor reports itself terminated.
  - `Executor#running_fibers -> Array[Fiber]`.

- [ ] **Step 1: Write failing specs.**
  - **Graceful shutdown:** `shutdown` lets in-flight sleeping tasks finish. `wait_for_termination(2)` returns true.
    `post` after shutdown returns false.
  - **Queued tasks dropped** (Review Focus 3): tasks queued but not started at `shutdown` are dropped and never run.
  - **Cooperative kill:** `kill` with tasks sleeping 10s: each gets `Async::Stop`, their `ensure` blocks run,
    `wait_for_termination(1)` returns true, and `on_abandon` is never called.
  - **Escalation:** `kill` with one task stuck in a pure-CPU `loop {}` and `kill_timeout` 0.3: `kill` returns within
    0.3s + 0.5s, `on_abandon` receives exactly that task's fiber, the reactor thread is dead, and
    `wait_for_termination(0)` is true.
  - **Waiting forever:** with `kill_timeout` nil, `kill` on a stuck task blocks (asserted with a 1s probe), and the
    spec cleans up by killing the thread.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement** kill as `Async::Stop` to every in-flight task. Wait up to the timeout on a
  `ConditionVariable` signalled when a reactor drains. For each reactor still busy, collect its running fibers, call
  `on_abandon`, then `Thread#kill` the reactor thread and mark it terminated.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** `git commit -m "Add kill escalation to executor"`

### Task 4: GoodJob integration: parsing, executor swap, guards, stats, cleanup

**Files:**
- Create:
  - `lib/good_job/async_executor/multi_scheduler_extension.rb`
  - `lib/good_job/async_executor/scheduler_extension.rb`
  - `lib/good_job/async_executor/configuration_extension.rb`
  - `lib/good_job/async_executor/connection_cleanup.rb`
- Modify: `lib/good_job/async_executor.rb` (install the prepends)
- Test:
  - `spec/good_job/async_executor/contract_spec.rb`
  - `spec/good_job/async_executor/integration_spec.rb`
  - `spec/good_job/async_executor/connection_cleanup_spec.rb`

**Interfaces:**
- Consumes: `QueueShape`, `Executor`
- Produces:
  - **Queue string parsing.** `MultiSchedulerExtension` overrides `from_configuration(configuration, **)`. It parses each
    `;` segment's count with `QueueShape.parse` and hands GoodJob the segment without the suffix. It passes the shape
    to `Scheduler.new` through a new keyword, `async_shape:` (default nil, meaning a thread pool, unchanged).
  - **Executor swap.** `SchedulerExtension`:
    - `initialize(..., async_shape: nil)` sets `@executor_options[:max_threads] = shape.max_concurrency` and builds the
      name as in Global Constraints;
    - `create_executor` builds `Executor` for fiber shapes, passing `kill_timeout: -> { GoodJob.configuration.shutdown_timeout }`
      and `on_abandon: ConnectionCleanup.method(:release)`;
    - `stats` merges `executor.stats_extras` for fiber shapes.
  - **Guards.** At fiber executor creation, `IsolationError` is raised unless `isolation_level == :fiber`, and the
    lock-strategy warning goes to `GoodJob.logger`.
  - **Rejecting the suffix elsewhere.** `ConfigurationExtension#max_threads` calls `QueueShape.reject_fiber_suffix!` on
    the raw option, env and rails-config values.
  - **`ConnectionCleanup.release(fibers) -> void`.** For each fiber, it finds ActiveRecord adapters whose
    `lease`/`owner` is that fiber in every `ActiveRecord::Base.connection_handler.connection_pool_list`, then:
    - drops it via `drop_raw_connection!` when it responds to it (pool gem present);
    - otherwise `disconnect!`s the adapter and `pool.remove`s it.

- [ ] **Step 1: Write failing specs.**
  - **`contract_spec`:**
    - for every method `GoodJob::Scheduler` calls on `executor` (grep-verified list: `post`, `running?`,
      `shuttingdown?`, `shutdown?`, `shutdown`, `kill`, `wait_for_termination`, `ready_worker_count`), `Executor`
      responds with a matching arity;
    - a `GoodJob::Scheduler` built with `async_shape: QueueShape.parse("2x5f", default_threads: 5)` reports
      `stats[:max_threads] == 10`, `stats[:reactors] == 2`, `stats[:fibers_per_reactor] == 5`, and a name containing
      `max_fibers=10 reactors=2`.
  - **`integration_spec`** (Postgres, `execution_mode: :async`, queues `"io:200f;cpu:2"`):
    - 200 `SleepJob`s (sleep 0.5) on `io` finish in under 2s;
    - `CpuJob`s on `cpu` run on non-reactor threads (thread name check);
    - `GOOD_JOB_THREADS=100f` raises `ArgumentError`;
    - `isolation_level = :thread` with a fiber segment raises `IsolationError` (restored after);
    - `lock_strategy :advisory` with a fiber segment logs the warning once.
  - **`connection_cleanup_spec`:** a fiber that leased a connection and took `pg_advisory_lock(42)` is passed to
    `release`. A separate `PG.connect` then sees no advisory lock 42 in `pg_locks`, and the pool has no lease for the
    dead fiber. Run it without the pool gem, and again with `active_record-async_connection_pool` (`raw_pool: true`).
  - **Restart** (Review Focus 4): kill-escalate a stuck job, then `GoodJob.restart`. A new job on the fiber segment
    runs, and the stuck job's advisory lock is gone.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.** Add `active_record-async_connection_pool` as a `path:` or git dev dependency in the
  Gemfile test group, pointing at `~/Projects/active_record-async_connection_pool` locally, and at the GitHub repo in
  CI once published. Until then, CI uses a `path:` checkout step.
- [ ] **Step 4: Run** the full suite. Expected: PASS.
- [ ] **Step 5: Commit** `git commit -m "Integrate executor with GoodJob"`

### Task 5: Every execution mode and GoodJob feature under fiber pools

**Files:**
- Test:
  - `spec/integration/modes_spec.rb`
  - `spec/integration/features_spec.rb`
  - `spec/support/good_job_cli.rb` (spawns `good_job start` in a subprocess and reaps it)
- Modify: lib files only to fix bugs found, each with a regression spec.

- [ ] **Step 1: Write failing specs.**
  - **Modes:**
    - `:external` via the real CLI subprocess with `--queues="io:100f;*:2"`: 100 sleep jobs finish in under 2s;
    - a pipe-delimited `"io:50f|*:2"` supervisor runs both pools;
    - `:inline` with `"io:100f"` accepts the string and runs the job in the caller.
  - **Mixed process** (Review Focus 5): fiber jobs record their thread names, all of which match `-reactor-`. Thread
    jobs record names that never do.
  - **Features under `io:50f`:**
    - a cron entry enqueues and runs;
    - `good_job_control_concurrency_with(perform_limit: 1)` keeps two jobs from overlapping;
    - a batch's callback fires;
    - a raising job retries and records its error;
    - with LISTEN/NOTIFY on, a newly enqueued job starts in under 0.5s without polling.
  - **Per-job state:** two concurrent jobs on one reactor each set and read a `Current` attribute and GoodJob's
    `CurrentThread.job`, and never see the other's.
  - **Lock strategies:** each of `:advisory`, `:skiplocked` and `:hybrid` runs 100 sleep jobs to completion with no
    leftover locks.
  - **With the pool gem** (`raw_pool: true, max_raw_connections: 3`, `:skiplocked`): 300 jobs each run one query,
    sleep 0.3s, then run one query. `pg_stat_activity` for the app never exceeds 3 plus GoodJob's notifier connection.
- [ ] **Step 2: Run.** Fix failures in lib with regression specs, one commit per fix (`Fix <cause>`).
- [ ] **Step 3: Run** the full suite 3 times. Expected: PASS every time.
- [ ] **Step 4: Commit** `git commit -m "Cover modes and features under fibers"`

### Task 6: Stuck jobs: shutdown parity per lock strategy

**Files:**
- Test: `spec/integration/stuck_job_spec.rb`
- Modify: lib only for fixes.

- [ ] **Step 1: Write failing specs.** For each lock strategy, with `shutdown_timeout` 1:
  - one job in a pure-CPU loop plus 5 sleeping jobs; `GoodJob.shutdown` returns in under 1s + 1s;
  - the sleeping jobs end exactly as GoodJob ends interrupted jobs under threads (compare with the same scenario on a
    thread segment `"io:6"`: same `performed_at`/`finished_at`/error columns and the same retry on the next run);
  - the stuck job's advisory lock (`pg_locks`) is gone;
  - a fresh process (`GoodJob.restart`) picks the stuck job up again.
- [ ] **Step 2: Run, fix, run.** Expected: PASS.
- [ ] **Step 3: Commit** `git commit -m "Verify stuck-job shutdown parity"`

### Task 7: Development reload gate with drain timeout

**Files:**
- Create: `lib/good_job/async_executor/reload_gate.rb`
- Modify:
  - `scheduler_extension.rb`: for fiber shapes, task blocks run inside `Rails.application.executor.wrap` instead of
    `reloader.wrap` when reloading is enabled;
  - `executor.rb` / `reactor.rb`: per-reactor share lock and drain.
- Test: `spec/integration/reloading_spec.rb` (a dummy-app environment with `config.enable_reloading = true`)

**Interfaces:**
- Produces:
  - `ReloadGate.enabled? -> bool` is `Rails.application.config.enable_reloading`.
  - `ReloadGate.reload_pending? -> bool` is the reloader's change check, or another thread waiting for exclusive
    unload.
  - `ReloadGate.reload!` performs the reload.
  - `Reactor`:
    - calls `ActiveSupport::Dependencies.interlock.start_running` when its in-flight count goes from 0 to 1, and
      `done_running` when it goes from 1 to 0;
    - before starting a queued task, if `reload_pending?`, it stops starting tasks until in-flight is 0, then releases
      and reloads, then resumes;
    - if the drain exceeds `kill_timeout`, it stops in-flight tasks with the Task 3 escalation, including `on_abandon`.

- [ ] **Step 1: Write failing specs.**
  - **Reload after drain:** a job class's `VERSION` constant changes on disk mid-run. Jobs started after the in-flight
    ones finish see the new value; in-flight jobs finish on the old one.
  - **No unload under running jobs:** in `:async` mode, a reload triggered from another thread (simulating a web
    request) never runs while a fiber job is mid-perform (the job records `const_defined?` before and after a sleep).
  - **Drain timeout:** a job stuck in a loop with `shutdown_timeout` 0.5 is interrupted within 0.5s + 1s, then
    retried on the reloaded code.
  - **No changes, no drain:** with no change, 200 jobs run back to back and the reactor never drains (instrumentation
    counter stays 0).
  - **Production untouched:** with `enable_reloading` false, the interlock is never touched (a spy on `start_running`
    is not called).
- [ ] **Step 2: Run, implement, run.** Expected: PASS.
- [ ] **Step 3: Commit** `git commit -m "Add development reload gate"`

### Task 8: Falcon `:async_server` and the GoodJob version matrix

**Files:**
- Create:
  - `spec/falcon_app/` (a minimal Rails app on Falcon with GoodJob `execution_mode :async_server`, queues `"io:100f"`,
    and a `/enqueue` endpoint);
  - `spec/falcon/async_server_spec.rb` (boots Falcon in a subprocess and reaps it; pattern from
    `~/Projects/active_record-async_connection_pool/spec/support/falcon_server.rb`);
  - `gemfiles/good_job_4_20.gemfile`, `gemfiles/good_job_latest.gemfile`, and one per minor between them that exists
    on rubygems.
- Modify: `.github/workflows/ci.yml` (a `good_job` matrix over the gemfiles via `BUNDLE_GEMFILE`; a `falcon` job)

- [ ] **Step 1: Write failing specs.**
  - GoodJob reports in-webserver under Falcon (`GoodJob.configuration.in_webserver?` from `/_stats`).
  - 100 enqueued sleep jobs run in-process as fibers and finish in under 2s, while `/ping` p95 stays under 100ms.
- [ ] **Step 2: Run** the contract and integration specs under every gemfile. If 4.20 fails the contract, raise the
  floor in the gemspec and README to the oldest passing minor, and note it.
- [ ] **Step 3: Commit** `git commit -m "Add Falcon and GoodJob version matrix"`

### Task 9: README

**Files:**
- Create: `README.md`. It follows the `active_record-async_connection_pool` README's structure and covers:
  - what it does, and the requirements;
  - installation, and the `isolation_level = :fiber` requirement;
  - queue syntax with examples, and the hazard that without the gem GoodJob reads `500f` as 500 threads;
  - choosing `Mf` vs `NxMf`;
  - database connections, and the recommended `active_record-async_connection_pool` with `:skiplocked`;
  - the lock-strategy warning;
  - shutdown and kill behaviour;
  - development reloading, including the drain and its timeout;
  - modes, stats, limitations (CPU-bound jobs, non-yielding C extensions);
  - development commands.

- [ ] **Step 1: Write it.** Verify every name against the code.
- [ ] **Step 2: Run** the documented commands exactly as written. Expected: PASS.
- [ ] **Step 3: Commit** `git commit -m "Add README"`
