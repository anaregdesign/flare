import Lean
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

open Lean

-- Include private and generated proofs. Fail if a theorem gains a
-- dependency outside Lean's three standard logical assumptions.
run_cmd do
  let env ← getEnv
  let mods := #[`Publication, `Dispatch, `Recovery, `Transport, `Whistle, `Schedule, `DeliveryPolicy, `Flow, `Settlement, `History]
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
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
