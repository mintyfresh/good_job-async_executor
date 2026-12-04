# good_job-async_executor: design

Status: draft for review, 2026-12-03. Target: GoodJob 4.x (studied against 4.24.1), ActiveRecord 8.1, Ruby >= 3.3,
the `async` gem (socketry).

## Intent

Let GoodJob run I/O-bound jobs as fibers, so thousands can be in flight in one process and a job waiting on an HTTP
response, a database query or a sleep yields to other jobs instead of holding a thread.

Today GoodJob's `Scheduler` runs every job as a task on a `Concurrent::ThreadPoolExecutor`, so in-flight jobs are
capped at `max_threads`, and an idle thread is wasted while it waits. Parlance's embeddings sync and terminology's
asset downloads are the first intended users; how those apps are configured today is not a constraint.

This is the second half of making a Postgres + GoodJob Rails stack work well under fibers. The first half,
`active_record-async_connection_pool`, keeps a small number of database connections shared across many fibers.

## Goals

- Per queue group, choose threads (GoodJob's current behaviour) or fibers, in one process.
- Queue syntax, in GoodJob's existing queue string (`config.good_job.queues`, `GOOD_JOB_QUEUES`, `--queues`):
  - `queues:N` is N threads, unchanged.
  - `queues:Mf` is one reactor thread running up to M fibers.
  - `queues:NxMf` is N reactor threads, each running up to M fibers (N times M in flight).
  - Example: `"+latency_30_seconds:5;embeddings,downloads:5x100f;*:3"`.
- Works in every execution mode:
  - `:external` and the CLI, including pipe-delimited subprocess pools.
  - `:async` and `:async_server` inside a web server (Falcon or Puma).
  - `:async_all`.
  - `:inline`: the suffix parses and is ignored, because inline jobs run in the caller's thread or fiber.
- Works with every lock strategy (`:advisory`, `:skiplocked`, `:hybrid`).
- Every GoodJob feature keeps working: cron, concurrency controls, batches, retries, the dashboard, process records and
  stats, LISTEN/NOTIFY, polling, cleanup, graceful shutdown.
- Shaped so the executor and the parser can be lifted into GoodJob as an upstream pull request with little change.

## Non-goals

- Making jobs themselves non-blocking. A job that does CPU work or calls a driver that doesn't yield (for example
  `mysql2`, or a C extension that blocks) stalls the other fibers on its reactor. `NxMf` limits how far that spreads.
- Sharing Falcon's reactor. GoodJob starts its schedulers while Rails boots, before Falcon's reactor exists, so fiber
  pools run on their own reactor threads in every mode.
- Replacing GoodJob's scheduling, polling, notifier, cron or timer-set threads. Only job execution moves to fibers.
- Carrying Rails per-request state into child fibers the job itself spawns.

## Anti-goals (failure even if it "works")

- A queue group the user marked as fibers silently running on threads, or the reverse.
- Jobs lost, or left locked forever, on shutdown, restart or kill.
- Per-job state (GoodJob's `CurrentThread`/`SafeState`, Rails executor state, ActiveRecord connection leases) leaking
  between fibers on the same reactor thread.
- A job that raises bringing down its reactor, and with it the other fibers on that reactor.

## Approaches considered

1. **Swap in an Async-backed executor (chosen).** The `Scheduler` keeps deciding what runs and when. Only the object
   it posts work to changes, from a `Concurrent::ThreadPoolExecutor` to an executor that runs each task as an Async
   task on a pool of reactor threads. This is the smallest change, every GoodJob feature keeps working, and it is the
   natural shape for an upstream pull request. The risk is coupling to the scheduler's private executor interface,
   which a GoodJob version matrix in CI covers.
2. **Write our own scheduler on GoodJob's job model and performer.** Rejected: it means rebuilding polling, notifier
   wakeups, caching of future jobs and shutdown, and it still depends on `JobPerformer` and the lock strategies, so it
   doesn't escape version coupling.
3. **Queue syntax alternatives.** A separate setting keyed by queue group was rejected as two settings that must
   agree, keyed by fragile strings. A whole process being fibers or threads was rejected because it can't mix them in
   `:async` mode inside a web server.

## Design (as decided)

### How it plugs in

- `MultiScheduler.from_configuration` splits the queue string on `;` and reads `max_threads` from each segment with
  `split(':')` and `to_i` (`multi_scheduler.rb:13-20`). The gem prepends a module that parses each segment's count
  first:
  - `N` stays a thread pool, as today.
  - `Mf` or `NxMf` becomes a fiber pool.
  - Anything else raises `ArgumentError` at boot, naming the segment.
- The gem strips the suffix before GoodJob's own code sees the count. Then it passes the fiber pool settings to that
  segment's `Scheduler`.
- A prepend on `Scheduler#create_executor` builds the gem's executor for fiber segments and GoodJob's
  `ThreadPoolExecutor` for everything else.
- `GOOD_JOB_THREADS` / `--max-threads` / `config.good_job.max_threads` given a fiber suffix (`100f`) raises at boot
  instead of being read by `to_i` as 100 threads. Fiber shapes belong in the queue string only. *(Claude's call.)*
- **Hazard:** without the gem loaded, GoodJob reads `500f` as 500 threads and `5x100f` as 5 threads, because of
  `to_i`. The README must say so, and the upstream pull request removes the hazard.

### The executor's contract

The `Scheduler` drives its executor through `Concurrent::Future`, `Concurrent::ScheduledTask` (via GoodJob's
`TimerSet`) and a few direct calls (`scheduler.rb:79-130, 138-186, 206-290`). The gem's executor duck-types exactly
that surface:
- `post(*args, &task)`, which is what `Future#execute` and `ScheduledTask` call.
- `running?`, `shuttingdown?`, `shutdown?`, `shutdown`, `kill` and `wait_for_termination(timeout)`.
- `ready_worker_count`: free fiber slots across all reactors, minus tasks queued but not yet started.
- Whatever `Scheduler#stats` and `Configuration.total_estimated_threads` read.

The builder enumerates that surface from the GoodJob source for every version in the CI matrix and pins it with a
contract spec.

### Reactors and fibers

- For `NxMf`, the executor starts N threads. Each runs one `Sync` reactor that takes tasks from a thread-safe queue
  and runs each in its own Async task, with a hard limit of M concurrent tasks per reactor.
- `post` sends a task to the reactor with the most free slots. It is thread-safe, because the scheduler, the timer
  set and the notifier all call it from their own threads.
- Each task runs in its own fiber. GoodJob already wraps every task in `Rails.application.reloader.wrap` or
  `executor.wrap` (`scheduler.rb:226-290`), so each job gets its own Rails executor scope in its own fiber.
- An exception that escapes a task is reported the way GoodJob reports thread errors (`GoodJob._on_thread_error`
  through the future's observer) and never kills the reactor.
- GoodJob's task block sets `Thread.current.name` and, with `lower_thread_priority`, `Thread.current.priority`. Under
  fibers these affect the whole reactor thread. That is harmless, and documented.

### Fiber isolation is required

- Per-job state lives in Rails' isolated execution state: GoodJob's `SafeState`/`CurrentThread` (changelog #1765) and
  ActiveRecord connection leases. Under `isolation_level = :thread`, every fiber on a reactor would share one job's
  state.
- So at boot, a fiber pool raises unless `ActiveSupport::IsolatedExecutionState.isolation_level == :fiber`, with a
  message that says how to set it. Thread pools are unaffected. *(Claude's call: raise rather than warn, because
  shared job state between fibers is silent corruption.)*

### Database connections

- Every in-flight fiber that queries takes an ActiveRecord lease.
- GoodJob already warns when its estimated threads exceed the ActiveRecord pool size
  (`Configuration.total_estimated_threads`, `configuration.rb:77-95`). Fiber pools report N x M as their
  `max_threads`, so that warning counts fibers.
- With `active_record-async_connection_pool` (`raw_pool: true`), the adapter pool defaults to 1024. Fibers share
  `max_raw_connections` and hold a physical connection only while a statement, transaction or pin needs one.
- That gem is a recommended companion, not a dependency. *(Claude's call: GoodJob users on plain ActiveRecord can
  still use fiber pools with a large enough `pool`.)*
- **`:advisory` and `:hybrid` lock strategies:**
  - The dequeue query's `pg_try_advisory_lock` holds a session lock for the length of the job.
  - Under the connection pool gem, detection pins the lease, so each in-flight job holds a physical connection.
  - This is correct but saves no connections.
  - A fiber pool under these strategies logs a warning at boot recommending `:skiplocked`.

### Shutdown, restart and kill

- `shutdown` stops new work and lets in-flight jobs finish. `wait_for_termination(timeout)` waits up to the timeout.
  `restart` builds a fresh executor, as GoodJob does today.
- **`kill` never hangs, and leaks nothing** *(decided by the user: hard-kill after a grace period)*.
  - `Scheduler#shutdown` calls `kill` then `wait_for_termination` with no timeout. Thread pools never hang there,
    because `Thread#kill` is immediate. A fiber only receives `Async::Stop` at its next yield, so a job in a CPU loop
    or a non-yielding C call would block shutdown forever.
  - The sequence:
    1. `kill` sends `Async::Stop` to every in-flight job fiber.
    2. It waits up to the kill grace for them to unwind: `GoodJob::AsyncExecutor.hard_stop_timeout` (default 5s, or
       `GOOD_JOB_ASYNC_EXECUTOR_HARD_STOP_TIMEOUT` when not set in code; read at each kill), bounded by the
       `shutdown_timeout` of the capsule the pool belongs to (the same configuration GoodJob's performer reads its lock
       strategy from) when that is shorter and not negative. Shutdown thus has two phases, as Resque's
       `RESQUE_PRE_SHUTDOWN_TIMEOUT` and `RESQUE_TERM_TIMEOUT`: GoodJob waits `shutdown_timeout` for jobs to finish,
       then the kill waits `hard_stop_timeout` for stopped jobs before killing; a stuck job holds shutdown up for about
       their sum, plus up to 0.5s per stuck reactor. *(Decided by the user: kill never hangs, and its second phase is a
       short setting of its own rather than another `shutdown_timeout`. GoodJob's default `shutdown_timeout` is -1, and
       GoodJob calls `kill` whenever its caller passes a non-negative timeout, so waiting forever there would hang.)*
    3. Any reactor thread that still has running fibers is killed with `Thread#kill`, one after another. A reactor in
       the middle of a development reload is never stopped or killed then: it is left until last, given up to another
       grace to finish the reload (no new reload starts once `kill` began), and killed only if it still has not.
  - **Connections:** `Thread#kill` does run the `ensure` blocks of a killed reactor's fibers, on the dying thread with
    a working scheduler, but out of order and possibly cut short (a yield inside a cancelled fiber's `ensure`
    re-raises the cancel), and they may check out or reconnect a session while unwinding. So `kill` snapshots the
    reactor's running fibers, kills the thread, waits a short bounded grace for it to die, and only then, before the
    pool reports itself stopped, closes every database connection those fibers still hold, found by their owner at
    that moment. Nothing uses those connections concurrently by then, unless the 0.5s grace runs out, in which case
    closing the connection is what unsticks the dying thread. A connection the unwinding fibers check back in (Rails'
    executor does, often before GoodJob's own `ensure` could unlock the job) is closed and removed instead of
    returning to the pool, since its session may still hold the job's locks. With `active_record-async_connection_pool`,
    their raw entries are dropped; without it, their leased adapters are disconnected and removed from the pool.
    Closing the session makes Postgres release that session's advisory locks and roll back any open transaction, so no
    job stays locked.
  - **The jobs themselves** end up as they would after a process crash, and GoodJob's existing interrupted-job handling
    applies on the next pickup.
  - The pool then reports itself terminated, so `wait_for_termination` returns.
- **Parity:** for jobs that do stop cooperatively, the result must match a killed thread: same lock release, same
  `GoodJob::InterruptError` handling and retry on the next pickup. The builder verifies this for each lock strategy.
  Tests cover a job stuck in a CPU loop under each lock strategy: shutdown returns within the timeout plus a margin,
  and the job is pickable afterwards (advisory lock released, `locked_by_id` handled as for a crashed process).

### Development code reloading

*(Decided by the user: reload after in-flight jobs finish, bounded by the shutdown timeout.)*

GoodJob wraps each job in `Rails.application.reloader.wrap`. Rails' reload lock
(`ActiveSupport::Concurrency::ShareLock`, still used for unloading in 8.1) tracks holders by thread. With many job
fibers on one reactor thread, a per-job wrap could let code unload while other fibers on that thread are mid-job, or
deadlock the reactor. So fiber pools take the reload lock per reactor, not per job.

Only active when `config.enable_reloading` is on. In production the reload lock is never touched.

1. **Holding the lock.** Each reactor thread holds the reload lock in shared mode while it has at least one job
   running, and releases it when it has none. The reactor thread is genuinely the holder, so a web request that wants
   to reload waits until that reactor is idle. Job fibers run inside `executor.wrap`, not `reloader.wrap`, so they
   never reload. Rails' executor hook still takes a share for each job fiber, but nested inside the reactor's own
   share, so it never waits. Active Job's own `reloader.wrap` around each job runs its block directly, because the
   reloader is marked active for the job's fiber; only the reactor reloads.
2. **Draining.** Before starting each new job, the reactor checks whether code has changed (the reloader's check) or
   another thread is waiting to unload. If either is true, it stops starting new jobs; queued tasks wait.
3. **Reloading.** When the reactor's in-flight count reaches zero, it releases the lock and the reload runs, either by
   the reactor itself or by whoever was waiting. Then it resumes starting jobs on the new code.
4. **Drain timeout.** If in-flight jobs haven't finished the drain grace (the capsule's `shutdown_timeout`, or
   `hard_stop_timeout` when it is negative or nil) of the drain starting, the reactor stops them as `kill` does (`Async::Stop`, then the escalation above, including closing their
   connections), so a job stuck in an infinite loop can't block reloading forever. The interrupted jobs are retried
   after the reload, on the new code. Under `:skiplocked` and `:hybrid`, a killed job keeps its row claim
   (`locked_by_id`): GoodJob releases it in an `ensure`, and a yield in a killed fiber's `ensure` re-raises the kill.
   So before a reactor is killed for replacement, the claims of the jobs its fibers run are read from their execution
   state (`GoodJob::CurrentThread.job`), and once it is dead they are released with GoodJob's own release (matching
   the original claim, so a newer one is untouched), on a thread of its own inside Rails' executor. On shutdown the
   claims are left, as on threads, for another process's cleanup once this one exits.

Limitation: child fibers a job spawns do not inherit the flag that marks the reloader as active for the job's fiber, so
a `reloader.wrap` or an Active Job `execute` inside one can reopen the race (a reload from a fiber while other jobs on
the reactor are mid-perform). Development only.

Tests:
- A code change is picked up by fiber jobs after in-flight jobs finish.
- A web-request reload in `:async` mode never unloads code under a running fiber job.
- A job stuck in a loop is interrupted after the drain timeout, then retried on reloaded code. For a job that yields,
  within `shutdown_timeout` + 1s of the change. For a job that never yields, the spec allows 2 x `shutdown_timeout` +
  5s *(relaxed from 1.5s)*: it is stopped only by killing its reactor, after `shutdown_timeout` more, and noticing the
  change takes longer too, because the reloader's check stats each watched file and every stat waits for Ruby's lock
  behind the spinning thread (2-4s in all on the dummy app).
- A reactor with no code changes never drains.

### Observability

- The scheduler's name and the "started scheduler" log line show the fiber shape, e.g.
  `queues=embeddings max_fibers=500 reactors=5`.
- `stats` keeps GoodJob's keys (`max_threads`, `active_threads`, `available_threads`, and so on) with fiber counts, so
  the dashboard and process records keep working. It adds `reactors` and `fibers_per_reactor`.

### Packaging

- A gem, `good_job-async_executor`. Its dependencies:
  - `good_job` `>= 4.23, < 5`. 4.19 made execution state fiber-safe and 4.20 added pipe-delimited subprocess pools;
    4.23 is the floor because it added the instance registry (`register_instance`) that the fiber scheduler calls;
    4.20 to 4.22 lack it. *(Claude's call.)*
  - `async` (>= 2);
  - `activesupport >= 8.1, < 8.2`, for fiber isolation; bounded above because the gem relies on Rails internals
    marked `:nodoc:` (`IsolatedExecutionState`, the reloader's `active_key`, `ShareLock#raw_state`).
- Layout, RuboCop, CI shape and inline RBS style follow the user's other gems and
  `active_record-async_connection_pool`. System tools come from `.mise.toml`.
- Postgres only, because GoodJob is Postgres-only. The test database runs in a Docker container for this gem, on its
  own port.

## Testing

- **Executor contract:** `Concurrent::Future` and `ScheduledTask` run through the executor. Covers `ready_worker_count`
  under load, thread-safe `post` from several threads, per-reactor limits, and shutdown, wait and kill.
- **Real GoodJob, end to end:**
  - 500 jobs that each sleep or wait on a slow local HTTP endpoint for 0.5s, on `500f`, finish in about 0.5s, not
    serially.
  - The same on `5x100f`.
  - A thread group in the same process still runs on threads.
- **Modes:**
  - `:external` via the real CLI in a subprocess, including a pipe-delimited pool;
  - `:async` in-process;
  - `:async_server` under a real Falcon server, verifying GoodJob detects it as a web server;
  - `:inline`: suffix accepted, job runs in the caller.
- **Features under fiber pools:** each lock strategy, cron, concurrency controls (`perform_limit`), batches, retries
  with the error recorded, and LISTEN/NOTIFY wakeup.
- **Shutdown and kill:** interrupted jobs are left in the same state as under threads.
- **Isolation guard:** booting a fiber pool under `:thread` isolation raises.
- **Per-job state:** two jobs on one reactor never see each other's `CurrentThread` or `Current` attributes.
- **With and without `active_record-async_connection_pool`:** under `:skiplocked` with the pool gem, `pg_stat_activity`
  never exceeds `max_raw_connections` while 500 jobs are in flight.
- **CI matrix:** GoodJob 4.x minors, from the lower bound to the latest.

## Left to the builder

- Module layout, class names, and how the parsed fiber settings travel from `MultiScheduler` to `Scheduler`.
- The exact executor surface per GoodJob version, pinned by the contract spec, and the resulting lower bound.
- How tasks are handed to reactors (`Thread::Queue` per reactor, or one shared queue), as long as `post` is
  thread-safe and the limits hold.
- Kill and interrupt parity details per lock strategy.
