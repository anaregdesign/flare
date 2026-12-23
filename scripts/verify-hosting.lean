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

example (n a b cap : Nat) : waitMillis n (earliest a b) cap =
    min (waitMillis n a cap) (waitMillis n b cap) := coalesce n a b cap
example (n d : Nat) (b : Bool) :
    waitMillis n d (recovery b) ≤ recovery b ∧ recovery b ≤ 5000 := recovery_bound n d b
example (n d t : Nat) (h : 0 < t) :
    waitMillis n d t = 0 ↔ 0 < d ∧ d ≤ n := deadline_reached n d t h
example (n a b r s : Nat) (h : s ≤ r) :
    waitMillis n (earliest a b) s ≤ waitMillis n a r := no_postponement n a b r s h
example (p : Phase) (h t : Bool) :
    storageReady p h t = true ↔ ¬ stopped p ∧ h = true ∧ t = true := storage_readiness p h t
example (p : Phase) (es : List Event) (hs : stopped p) (h t : Bool) :
    storageReady (es.foldl step p) h t = false := drained_probes p es hs h t
example : storageReady .idle true true = true ∧ ready .idle true true true = false := rpc_only

open Lean in
run_cmd do
  let env ← getEnv
  let some idx := env.getModuleIdx? `Hosting | throwError "Missing Hosting module"
  let required := #[`Hosting.scope, `Hosting.direct_only, `Hosting.trust, `Hosting.bounded,
                    `Hosting.pressure, `Hosting.readiness, `Hosting.preserved, `Hosting.after_drain,
                    `Hosting.closed, `Hosting.progress, `Hosting.coalesce, `Hosting.recovery_bound,
                    `Hosting.deadline_reached, `Hosting.no_postponement, `Hosting.storage_readiness,
                    `Hosting.drained_probes, `Hosting.rpc_only, `Hosting.push_spare,
                    `Hosting.push_restore, `Hosting.push_refused, `Hosting.push_boundaries,
                    `Hosting.ack_independent, `Hosting.reusable_exact, `Hosting.hint_selected,
                    `Hosting.hint_independent, `Hosting.prefix_no_postponement,
                    `Hosting.prefix_bounded, `Hosting.rotation_bounded]
  let mut checked := #[]
  for decl in env.header.moduleData[idx]!.constants do
    if decl.isAxiom then throwError "Unexpected assumption {decl.name}"
    if decl.isTheorem then checked := checked.push decl.name
    for a in ← collectAxioms decl.name do
      unless #[`propext, `Classical.choice, `Quot.sound].contains a do
        throwError "{decl.name} depends on {a}"
  for n in required do
    unless checked.contains n do throwError "Missing theorem {n}"

def main (args : List String) : IO Unit := do
  if args == ["workers"] then
    for workers in [1, 2, 8] do
      for used in List.range (pushCapacity workers + 1) do
        let held := acquirePush workers used
        IO.println s!"permit {workers} {used} {held.isSome} {held.map (· - 1) |>.getD used}"
    for index in List.finRange 8 do
      for other in List.finRange 8 do
        for hint in [0, 9999, 10000, 10001] do
          let due := hintPrefix (fun _ => 10000) index hint other
          IO.println s!"prefix {index.val} {other.val} {hint} {due}"
    for checks in [0, 1, 2] do
      for writes in [0, 1] do
        for failed in [false, true] do
          IO.println s!"reuse {checks} {writes} {failed} {reusable checks writes failed}"
    return
  let slots := [("missing", Slot.missing), ("empty", .empty), ("invalid", .invalid), ("valid", .valid)]
  for standalone in [false,true] do
    for (a, ca) in slots do
      for (b, cert) in slots do
        IO.println s!"config\t{standalone}\t{a}\t{b}\t{accepts standalone ca cert}"
  for (name, p) in [("pull", Pool.pull), ("calls", .calls), ("settlements", .settlements), ("operations", .operations)] do
    for n in [capacity p - 1, capacity p] do
      IO.println s!"pool\t{name}\t{n}\t{(reserve p n).isSome}"
  let deadlines := [0, 9999, 10000, 10001, 11000, 15000, 15001, 9223372036854775807]
  for busy in [false, true] do
    for a in deadlines do
      for b in deadlines do
        let wait := waitMillis 10000 (earliest a b) (recovery busy)
        IO.println s!"wait\t{busy}\t{a}\t{b}\t{wait}"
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
    IO.println s!"run\t{i}\topen\t{ready p true true true}\t{storageReady p true true}"
    for (label, e) in events do
      p := step p e
      IO.println s!"run\t{i}\t{label}\t{ready p true true true}\t{storageReady p true true}"
