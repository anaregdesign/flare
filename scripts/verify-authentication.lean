import Lean
import Authentication
open Authentication

example (c : Chain) (us : List (Option String)) (header id : String) :
    identity c us header = some id ↔ c = .verified ∧ us = [some id] := Authentication.exact c us header id
example (us : List (Option String)) (h : String) :
    identity .absent us h = none ∧ identity .unverified us h = none := unauthenticated us h
example (a b : Option String) (rest : List (Option String)) (h : String) :
    identity .verified (a :: b :: rest) h = none := ambiguous a b rest h
example (c : Chain) (us : List (Option String)) (a b : String) :
    identity c us a = identity c us b := header_independent c us a b
example (id : Option String) (g : List String) :
    permit id g = .allowed ↔ ∃ caller, id = some caller ∧ caller ∈ g := allowed_iff id g
example (id : Option String) : permit id [] ≠ .allowed := closed id
example (id : String) (g : List String) (h : String) :
    permit (identity .verified [some id] h) g = permit (some id) g := direct_parity id g h

open Lean in
run_cmd do
  let env ← getEnv
  let some idx := env.getModuleIdx? `Authentication
    | throwError "Authentication module missing"
  let required := #[`Authentication.exact, `Authentication.unauthenticated,
    `Authentication.ambiguous, `Authentication.header_independent, `Authentication.allowed_iff,
    `Authentication.closed, `Authentication.direct_parity]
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
  let chains := [("absent", Chain.absent), ("unverified", .unverified), ("verified", .verified)]
  let app := some "spiffe://example.org/app"
  let other := some "spiffe://example.org/other"
  let cases : List (String × List (Option String)) :=
    [("missing", []), ("invalid", [none]), ("one", [app]), ("other", [other]),
     ("duplicate", [app,app]), ("multiple", [app,other]), ("mixed", [none,app])]
  for (kind, c) in chains do
    for (label, us) in cases do
      IO.println s!"{kind}\t{label}\t{(identity c us "forged").getD "-"}"
