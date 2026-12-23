import Lean
import Scale
import Receiver
import Handoff
import Namespace
import Hosting
import Authentication
import ServiceOperations
import Configuration
import Publication
import Dispatch
import Recovery
import Transport
import Whistle
import Schedule
import DeliveryPolicy
import Flow
import Settlement
import PushContinue
import History
import Sdk
import ClientParity

open Lean

-- Include private and generated proofs. Fail if a theorem gains a
-- dependency outside Lean's three standard logical assumptions.
run_cmd do
  let env ← getEnv
  let mods := #[`Scale, `Receiver, `Handoff, `Namespace, `Hosting, `Authentication, `ServiceOperations, `Configuration, `Publication, `Dispatch, `Recovery, `Transport, `Whistle, `Schedule, `DeliveryPolicy, `Flow, `Settlement, `PushContinue, `History, `Sdk, `ClientParity]
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
  -- Require public contract lemmas as well as checking their dependencies.
  for required in #[ `Whistle.Scale.partition_range, `Whistle.Scale.high_partition, `Whistle.Scale.slot_roundtrip, `Whistle.Scale.slot_unique, `Whistle.Scale.quota, `Whistle.Scale.exact, `Whistle.Scale.oversized, `Whistle.Scale.large, `Whistle.Scale.preserved, `Whistle.Scale.pending, `Whistle.Scale.selected, `Whistle.Scale.assigned_exact, `Whistle.Scale.standby, `Whistle.Scale.unchanged, `Whistle.Scale.stale, `Whistle.Scale.bounded_cleanup, `Whistle.Scale.independent,
      `Hosting.push_spare, `Hosting.push_restore, `Hosting.push_refused,
      `Hosting.push_boundaries, `Hosting.ack_independent, `Hosting.reusable_exact,
      `Hosting.hint_selected, `Hosting.hint_independent, `Hosting.prefix_no_postponement,
      `Hosting.prefix_bounded, `Hosting.rotation_bounded,
      `Whistle.PushContinue.stopped_reply, `Whistle.PushContinue.uncertain_stop,
      `Whistle.PushContinue.stays_fenced, `Whistle.PushContinue.Examples.lost_then_restart,
      `Whistle.PushContinue.marker_bound, `Whistle.PushContinue.ack_requires_settlement,
      `Whistle.PushContinue.stalled, `Whistle.PushContinue.overflow,
      `Whistle.PushContinue.exact_more, `Whistle.PushContinue.success_iff,
      `Whistle.PushContinue.disabled, `Whistle.PushContinue.continuation,
      `Whistle.PushContinue.no_retire, `Whistle.PushContinue.exhausted,
      `Whistle.PushContinue.stale, `Whistle.PushContinue.conflict,
      `Whistle.PushContinue.no_blind_retry, `Whistle.PushContinue.committed_more,
      `Whistle.PushContinue.initial, `Whistle.PushContinue.stable,
      `Whistle.PushContinue.failure_safe, `Whistle.PushContinue.close_safe,
      `Whistle.PushContinue.settle_safe, `Whistle.PushContinue.preserves,
      `Whistle.PushContinue.trace, `Whistle.PushContinue.bounded_attempt,
      `Whistle.PushContinue.fresh, `Whistle.PushContinue.paused,
      `Whistle.PushContinue.elapsed, `Whistle.PushContinue.duplicate,
      `Whistle.PushContinue.old_cycle, `Whistle.PushContinue.old_attempt,
      `Whistle.PushContinue.late, `Whistle.PushContinue.dispatch_fence,
      `Whistle.PushContinue.Examples.long_run, `Whistle.PushContinue.Examples.interleaved,
      `Whistle.PushContinue.Examples.protocol, `Whistle.PushContinue.Examples.uncertainty,
      `Whistle.PushContinue.Examples.cutoff,
      `Whistle.Receiver.independent, `Whistle.Receiver.exact, `Whistle.Receiver.capacity,
      `Whistle.Receiver.bind_iff, `Whistle.Receiver.blocked, `Whistle.Receiver.returned,
      `Whistle.Receiver.parked_until_resume, `Whistle.Receiver.parked_free,
      `Whistle.Receiver.spare, `Whistle.Receiver.bytes,
      `Whistle.Handoff.preserved, `Whistle.Handoff.drained, `Whistle.Handoff.exact,
      `Whistle.Handoff.unchanged, `Whistle.Handoff.stale, `Whistle.Handoff.fencedOpen, `Whistle.Handoff.takeover,
      `Whistle.Handoff.retry_exact, `Whistle.Handoff.retry_committed,
      `Whistle.Handoff.trigger, `Whistle.Handoff.coalesce,
      `Whistle.Namespace.exact, `Whistle.Namespace.ascii, `Whistle.Namespace.injective,
      `Whistle.Namespace.selected, `Whistle.Namespace.advances, `Whistle.Namespace.fresh,
      `Whistle.Namespace.reopen, `Whistle.Namespace.winner, `Whistle.Settlement.push_rechecked, `Whistle.Settlement.push_only_conflict_retries,
      `Whistle.Settlement.push_cutoff, `Whistle.Settlement.push_unknown_stops,
      `Whistle.Settlement.push_conflicts_preserve, `Whistle.Settlement.push_success_window,
      `Whistle.Settlement.push_safe, `Whistle.Settlement.push_ninth_submission] do
    unless (env.find? required).any (·.isTheorem) do
      throwError "Missing required theorem {required}"
  let mut thms : Nat := 0
  for (name, info) in env.constants.toList do
    if let some index := env.getModuleIdxFor? name then
      if mods.contains env.allImportedModuleNames[index.toNat]! then
        if let .axiomInfo _ := info then
          throwError "Unexpected assumption {name}"
        if let .thmInfo _ := info then
          for a in ← Lean.collectAxioms name do
            unless allowed.contains a do
              throwError "Theorem {name} depends on {a}"
          thms := thms + 1
  logInfo m!"{mods.size} modules, {thms} checked theorem declarations."

-- Issue #58. Check key statements independently of declaration names.
section
open Whistle Whistle.PushContinue

example (p : Policy) (s : Head) (f : Frame) (n : Nat) :
    classify p s f = .more n ↔
      f.obs.observed < DeliveryPolicy.pushDeadline f.obs.lease f.obs.sent f.obs.timeout ∧
      f.obs.observedTick < f.obs.sentTick + f.obs.timeout ∧ f.obs.status = 409 ∧
      s.continued < p.limit ∧ s.progress < n ∧ n = marker f.values :=
  exact_more p s f n

example (p : Policy) (s : Head) (f : Frame) (now sample n offset : Nat)
    (more : classify p s f = .more n) :
    let t := close p s f now sample
    t.job = s.job ∧ t.cycle = s.cycle ∧ t.attempt = s.attempt ∧ t.phase = .idle ∧
    t.due = now ∧ t.progress = n ∧ s.progress < n ∧ t.continued = s.continued + 1 ∧
    t.failures = s.failures ∧ watermark t offset = offset :=
  continuation p s f now sample n offset more

example (p : Policy) (j : Job) (as : List Action) :
    (run p { job := j } as).attempt ≤ 65567 :=
  bounded_attempt p j as

example (p : Policy) (s : Head) (f : Frame) (sample : Nat)
    (r : Settlement.PushRead) (rs : List Settlement.PushRead) (other : r.reply ≠ .conflict) :
    settle p s f sample (r :: rs) = settle p s f sample [r] :=
  no_blind_retry p s f sample r rs other

example (p : Policy) (s : Head) (as : List Action) (ok : Safe p s) :
    Fenced s.cycle s.attempt (run p (stop s) as) :=
  stays_fenced p (stop s) as ok _ _ (by simp [Fenced, stop])
end
