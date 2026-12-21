import Lean
import ServiceOperations

open ServiceOperations

example : ([Product.flashlight, .searchlight, .whistle].flatMap
    (fun p => families.map (name p))).Nodup := distinct
example (f : Family) : f ∈ families := complete f
example (f : Family) : kind f = "COUNTER" ↔ f = .requests ∨ f = .rejections := counters f
example (f : Family) : kind f = "HISTOGRAM" ↔ f = .duration := histogram f
example (f : Family) :
    labels f = "method" ∨ labels f = "code,method" ↔
      f = .requests ∨ f = .duration ∨ f = .active := handler_labels f
example (f : Family) :
    labels f = "pool" ∨ labels f = "pool,reason" ↔
      f = .rejections ∨ f = .occupied ∨ f = .capacity := admission_labels f
example (d h : Bool) : status .live d h = 204 := live d h
example (d h : Bool) : status .ready d h = (if d = false ∧ h = true then 204 else 503) := ready d h

open Lean in
run_cmd do
  let env ← getEnv
  let some idx := env.getModuleIdx? `ServiceOperations
    | throwError "ServiceOperations module missing"
  let required := #[`ServiceOperations.distinct, `ServiceOperations.complete,
    `ServiceOperations.counters, `ServiceOperations.histogram, `ServiceOperations.handler_labels,
    `ServiceOperations.admission_labels, `ServiceOperations.live, `ServiceOperations.ready]
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
  let mut checked := #[]
  for decl in env.header.moduleData[idx]!.constants do
    if decl.isAxiom then throwError "Unexpected assumption {decl.name}"
    if decl.isTheorem then checked := checked.push decl.name
    for ax in ← collectAxioms decl.name do
      unless allowed.contains ax do
        throwError "{decl.name} depends on {ax}"
  for n in required do
    unless checked.contains n do
      throwError "Missing theorem {n}"

def main : IO Unit := do
  for f in families do
    IO.println s!"{suffix f}\t{kind f}\t{labels f}"
