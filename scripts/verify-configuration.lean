import Lean
import Configuration

open ServerConfig

-- Freeze the statements independently of the model and require actual proofs.
example (s : Slot) : resolve .required s = .explicit ↔ s = .valid :=
  required_iff s

example : resolve .required .missing = .reject :=
  missing_required

example (s : Slot) : resolve .forbidden s = .skip ↔ s = .missing :=
  forbidden_iff s

example (r : Rule) :
    resolve r .empty = .reject ∧ resolve r .invalid = .reject :=
  invalid_rejected r

example (r : Rule) (s : Slot) :
    resolve r s = .fallback ↔ r = .defaulted ∧ s = .missing :=
  default_iff r s

example (p : Profile) (m : Mode) (s e : Slot) :
    select p m s e = .direct ↔
      (m = .direct ∨ (p = .directOnly ∧ m = .missing)) ∧ s = .valid ∧ e = .missing :=
  direct_iff p m s e

example (p : Profile) (m : Mode) (s e : Slot) :
    select p m s e = .gateway ↔
      p = .both ∧ m = .gateway ∧ e = .valid ∧ s = .missing :=
  gateway_iff p m s e

example (s e : Slot) :
    select .directOnly .gateway s e = .reject ∧
    select .both .missing s e = .reject ∧
    ∀ p, select p .invalid s e = .reject ∧ select p .empty s e = .reject :=
  unsupported s e

example (cmd : Option Profile) (k : String) (a b : String → Snapshot)
    (h : a k = b k) : load cmd k a = load cmd k b :=
  deterministic cmd k a b h

example (cmd : Option Profile) (k other : String) (env : String → Snapshot)
    (x : Snapshot) (h : k ≠ other) :
    load cmd k (fun j => if j = other then x else env j) = load cmd k env :=
  isolated cmd k other env x h

open Lean in
run_cmd do
  let env ← getEnv
  let some idx := env.getModuleIdx? `Configuration
    | throwError "Configuration module missing"
  let required := #[`ServerConfig.required_iff,
    `ServerConfig.missing_required,
    `ServerConfig.forbidden_iff,
    `ServerConfig.invalid_rejected,
    `ServerConfig.default_iff,
    `ServerConfig.direct_iff,
    `ServerConfig.gateway_iff,
    `ServerConfig.unsupported,
    `ServerConfig.deterministic,
    `ServerConfig.isolated]
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
  let mut checked := #[]
  for decl in env.header.moduleData[idx]!.constants do
    if decl.isAxiom then throwError "Unexpected assumption {decl.name}"
    if decl.isTheorem then checked := checked.push decl.name
    for ax in ← collectAxioms decl.name do
      unless allowed.contains ax do
        throwError "{decl.name} depends on {ax}"
  for name in required do
    unless checked.contains name do
      throwError "Missing theorem {name}"

private def slots : List (String × Slot) :=
  [("missing", .missing), ("empty", .empty), ("invalid", .invalid), ("valid", .valid)]

private def outcome : Result → String
  | .reject => "reject"
  | .skip => "skip"
  | .explicit => "explicit"
  | .fallback => "fallback"

private def selection : Route → String
  | .reject => "reject"
  | .direct => "direct"
  | .gateway => "gateway"

def main : IO Unit := do
  let rules : List (String × Rule) :=
    [("required", .required), ("optional", .optional),
     ("defaulted", .defaulted), ("forbidden", .forbidden)]
  for (name, r) in rules do
    for (state, s) in slots do
      IO.println s!"field\t{name}\t{state}\t{outcome (resolve r s)}"
  let modes : List (String × Mode) :=
    [("missing", .missing), ("empty", .empty), ("invalid", .invalid),
     ("direct", .direct), ("gateway", .gateway)]
  let profiles : List (String × Profile) := [("both", .both), ("directOnly", .directOnly)]
  for (name, p) in profiles do
    for (mode, m) in modes do
      for (seeds, s) in slots do
        for (endpoint, e) in slots do
          IO.println s!"{name}\t{mode}\t{seeds}\t{endpoint}\t{selection (select p m s e)}"
