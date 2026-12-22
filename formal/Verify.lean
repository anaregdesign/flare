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
import History
import Sdk
import ClientParity

open Lean

-- Include private and generated proofs. Fail if a theorem gains a
-- dependency outside Lean's three standard logical assumptions.
run_cmd do
  let env ← getEnv
  let mods := #[`Scale, `Receiver, `Handoff, `Namespace, `Hosting, `Authentication, `ServiceOperations, `Configuration, `Publication, `Dispatch, `Recovery, `Transport, `Whistle, `Schedule, `DeliveryPolicy, `Flow, `Settlement, `History, `Sdk, `ClientParity]
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
  -- Require public contract lemmas as well as checking their dependencies.
  for required in #[ `Whistle.Scale.partition_range, `Whistle.Scale.high_partition, `Whistle.Scale.slot_roundtrip, `Whistle.Scale.slot_unique, `Whistle.Scale.quota, `Whistle.Scale.exact, `Whistle.Scale.oversized, `Whistle.Scale.large, `Whistle.Scale.preserved, `Whistle.Scale.pending, `Whistle.Scale.selected, `Whistle.Scale.assigned_exact, `Whistle.Scale.standby, `Whistle.Scale.unchanged, `Whistle.Scale.stale, `Whistle.Scale.bounded_cleanup, `Whistle.Scale.independent,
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
