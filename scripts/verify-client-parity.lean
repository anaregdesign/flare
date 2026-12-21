import Lean
import ClientParity

open ClientParity

-- Type-check the public claims independently of their proofs.
example (s : State) (r : Route) (c : Call) :
    step s r c = invoke s c := boundary s r c

example (s : State) (xs : List (Route × Call)) :
    run s xs = run s (xs.map fun x => (.direct, x.2)) := parity s xs

example (s : State) (r : Route) :
    step s r .invalid = (s, .invalidArgument) ∧
    step s r .denied = (s, .denied) := rejection s r

example (s : State) (a b : Route) :
    run s [(a, .write), (b, .read)] =
      (⟨true, s.submissions + 1⟩, [.ok, .ok]) := accepted s a b

example (a b : Route) (committed : Bool) :
    run fresh [(a, .lost committed), (b, .read)] =
      (⟨committed, 1⟩, [.unknown, if committed then .ok else .notFound]) :=
  reconcile a b committed

example (s : State) (xs : List (Route × Call)) :
    (run s xs).1.submissions =
      s.submissions + xs.countP (fun x => isSubmission x.2) := submissions s xs

example (s : State) (known : Option Bool) (h : sound s known)
    (xs : List (Route × Call)) :
    sound (run s xs).1 ((run s xs).2.foldl observe known) := knowledge s known h xs

open Lean in
run_cmd do
  let env ← getEnv
  let some idx := env.getModuleIdx? `ClientParity
    | throwError "ClientParity module missing"
  let required := #[`ClientParity.boundary, `ClientParity.parity, `ClientParity.rejection,
    `ClientParity.accepted, `ClientParity.reconcile, `ClientParity.submissions, `ClientParity.knowledge]
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
  let mut checked := #[]
  for decl in env.header.moduleData[idx]!.constants do
    if decl.isTheorem then checked := checked.push decl.name
    for ax in ← collectAxioms decl.name do
      unless allowed.contains ax do
        throwError "{decl.name} depends on {ax}"
  for name in required do
    unless checked.contains name do
      throwError "Missing theorem {name}"

def routeName : Route → String
  | .direct => "direct"
  | .remote => "remote"

def callName : Call → String
  | .write => "write"
  | .read => "read"
  | .invalid => "invalid"
  | .denied => "denied"
  | .lost _ => "lost"

def statusName : Status → String
  | .ok => "ok"
  | .invalidArgument => "invalid_argument"
  | .notFound => "not_found"
  | .denied => "denied"
  | .unknown => "unknown"

def emit (id : Nat) (a b : Route) : IO Unit := do
  let xs : List (Route × Call) := [(a, .invalid), (b, .read), (a, .write),
                                  (b, .read), (b, .invalid), (a, .read)]
  let results := (run fresh xs).2
  unless results.length == xs.length do
    throw (IO.userError "Incomplete observation trace")
  for (r, c) in xs, status in results do
    IO.println s!"{id}\t{routeName r}\t{callName c}\t{statusName status}"

def main : IO Unit := do
  emit 1 .direct .remote
  emit 2 .remote .direct
