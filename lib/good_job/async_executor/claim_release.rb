# typed: true
# frozen_string_literal: true

module GoodJob
  module AsyncExecutor
    # Gives back the row claims (`locked_by_id`) of jobs whose reactor was killed and replaced for a development reload.
    #
    # Under `:skiplocked` and `:hybrid` a job is claimed by setting its `locked_by_id` to the process, and GoodJob
    # releases that claim in an `ensure` once the job ends. A killed fiber's `ensure` blocks are cut short at their
    # first yield (a yield re-raises the kill), so the claim stays, and GoodJob never picks the job up again while the
    # process lives: only another process's cleanup releases it, after this one exits. On shutdown that is GoodJob's
    # behaviour on threads too, but a reactor replaced for a reload leaves the process running, so its jobs' claims
    # are released here, the way GoodJob's own cleanup releases them, and the jobs are retried as interrupted.
    module ClaimRelease
      # A job a fiber was running when its reactor was replaced, and the claim it held then.
      Claim = Struct.new(:job, :locked_by_id, :locked_at)

      class << self
        # Reads the claims of the jobs the fibers are running, before their reactor is killed (unwinding resets
        # `GoodJob::CurrentThread`), and returns a callable that releases them once it is dead. The release runs on a
        # thread of its own, within Rails' executor: GoodJob's models reload in development, and the caller (the
        # executor's watchdog) must not wait on a reload that may itself be waiting on another reactor's drain.
        #
        #: (Array[Fiber], scheduler: untyped) -> ^() -> void
        def prepare(fibers, scheduler:)
          claims = fibers.filter_map { |fiber| claim_of(fiber) }
          -> { release_later(claims, scheduler) unless claims.empty? }
        end

        # The claim of the job the fiber is running, from its isolated execution state, or nil.
        #
        #: (Fiber) -> Claim?
        def claim_of(fiber)
          job = ActiveSupport::IsolatedExecutionState.share_with(fiber) { GoodJob::CurrentThread.job }
          return unless job && job.locked_by_id.present? && job.locked_at

          Claim.new(job, job.locked_by_id, job.locked_at)
        end

        # Releases each claim if the job still holds it: a claim already released, or a newer one, is left alone.
        #
        # GoodJob retries a release that fails on a lost connection until its worker's scheduler stops running; the
        # scheduler is set for this thread as GoodJob sets it for its own workers, so that holds here too.
        #
        #: (Array[Claim], untyped) -> void
        def release(claims, scheduler)
          GoodJob::SafeState[:good_job_scheduler] = scheduler
          claims.each { |claim| release_claim(claim) }
        ensure
          GoodJob::SafeState.delete(:good_job_scheduler)
        end

      private

        #: (Array[Claim], untyped) -> Thread
        def release_later(claims, scheduler)
          Thread.new do
            Thread.current.name = 'good_job-async_executor-claim-release'
            wrap { release(claims, scheduler) }
          rescue Exception => error # rubocop:disable Lint/RescueException
            report(error)
          end
        end

        # GoodJob's own release (4.23.1 and later); GoodJob 4.23.0 has none, and matches the claim the same way here.
        #
        #: (Claim) -> void
        def release_claim(claim)
          model = GoodJob::Job
          if model.respond_to?(:release_lock_claim, true)
            model.send(:release_lock_claim, claim.job, locked_by_id: claim.locked_by_id, locked_at: claim.locked_at)
          else
            attributes = { locked_by_id: nil, locked_at: nil }
            attributes[:lock_type] = nil if model.lock_type_column_exists?
            model.where(id: claim.job.id, locked_by_id: claim.locked_by_id, locked_at: claim.locked_at)
              .update_all(attributes) # rubocop:disable Rails/SkipsModelValidations
          end
        end

        #: [T] () { () -> T } -> T
        def wrap(&block)
          if defined?(::Rails) && ::Rails.respond_to?(:application) && ::Rails.application
            ::Rails.application.executor.wrap(&block)
          else
            yield
          end
        end

        #: (Exception) -> void
        def report(error)
          if GoodJob.respond_to?(:_on_thread_error)
            GoodJob._on_thread_error(error)
          else
            warn("#{self}: #{error.class}: #{error.message}")
          end
        end
      end
    end
  end
end
