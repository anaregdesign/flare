import Lean
import Hosting

open Hosting ServerConfig

example (s : Bool) (ca cert : Slot) :
    accepts s ca cert = true ↔ ca = .valid ∧ (s = false ∨ cert = .valid) := scope s ca cert
example (m : Mode) (a b : Slot) :
    select .directOnly m a b = .direct ↔
    (m = .direct ∨ m = .missing) ∧ a = .valid ∧ b = .missing := direct_only m a b
example (m v p : Bool) (names : List (Option String)) (h id : String) :
    caller m v p names h = some id ↔
    m = true ∧ v = true ∧ p = true ∧ names = [some id] := trust m v p names h id
example (p : Pool) (n k : Nat) (a : reserve p n = some k) :
    k ≤ capacity p ∧ k - 1 = n := bounded p n k a
example : reserve .pull 32 = none ∧ reserve .settlements 15 = some 16 ∧
    reserve .operations 7 = some 8 ∧ reserve .calls 31 = some 32 := pressure
example (p : Phase) (s h t : Bool) :
    ready p s h t = true ↔ p = .running ∧ s = true ∧ h = true ∧ t = true := readiness p s h t
example (p : Phase) (e : Event) (h : stopped p) : stopped (step p e) := preserved p e h
example (p : Phase) (events : List Event) (h : stopped p) :
    stopped (events.foldl step p) := after_drain p events h
example (es : List Event) : es.foldl step .closed = .closed := Hosting.closed es
example : ready (step .idle .start) true true true = true ∧
    step .running .start = .running ∧ step .running .exit = .idle ∧
    step .idle .drain = .draining ∧ step .running .drain = .draining := progress

open Lean in
run_cmd do
  let env ← getEnv
  let some idx := env.getModuleIdx? `Hosting | throwError "Missing Hosting module"
  let required := #[`Hosting.scope, `Hosting.direct_only, `Hosting.trust, `Hosting.bounded,
                    `Hosting.pressure, `Hosting.readiness, `Hosting.preserved, `Hosting.after_drain,
                    `Hosting.closed, `Hosting.progress]
  let mut checked := #[]
  for decl in env.header.moduleData[idx]!.constants do
    if decl.isAxiom then throwError "Unexpected assumption {decl.name}"
    if decl.isTheorem then checked := checked.push decl.name
    for a in ← collectAxioms decl.name do
      unless #[`propext, `Classical.choice, `Quot.sound].contains a do
        throwError "{decl.name} depends on {a}"
  for n in required do
    unless checked.contains n do throwError "Missing theorem {n}"

def main : IO Unit := do
  let slots := [("missing", Slot.missing), ("empty", .empty), ("invalid", .invalid), ("valid", .valid)]
  for standalone in [false,true] do
    for (a, ca) in slots do
      for (b, cert) in slots do
        IO.println s!"config\t{standalone}\t{a}\t{b}\t{accepts standalone ca cert}"
  for (name, p) in [("pull", Pool.pull), ("calls", .calls), ("settlements", .settlements), ("operations", .operations)] do
    for n in [capacity p - 1, capacity p] do
      IO.println s!"pool\t{name}\t{n}\t{(reserve p n).isSome}"
  for modern in [false,true] do
    for verified in [false,true] do
      for product in [false,true] do
        let id := caller modern verified product [some "spiffe://example.org/app"] "forged"
        IO.println s!"trust\t{modern}\t{verified}\t{product}\t{id.isSome}"
  let paths : List (List (String × Event)) :=
    [[("start", .start), ("again", .start), ("exit", .exit), ("start", .start),
      ("drain", .drain), ("blocked", .start), ("close", .close), ("close", .close)],
     [("drain", .drain), ("blocked", .start), ("close", .close)],
     [("start", .start), ("close", .close), ("blocked", .start)]]
  for (i, events) in paths.zipIdx.map Prod.swap do
    let mut p := Phase.idle
    IO.println s!"run\t{i}\topen\t{ready p true true true}"
    for (label, e) in events do
      p := step p e
      IO.println s!"run\t{i}\t{label}\t{ready p true true true}"
