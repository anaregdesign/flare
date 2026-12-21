/- The TLS verifier and URI parser classify the evidence. Only a verified
   leaf contributes names. Headers are untrusted. -/
namespace Authentication

inductive Chain where
  | absent | unverified | verified
  deriving DecidableEq

-- A malformed URI contributes none, preserving the number of SAN entries.
def identity (chain : Chain) (uris : List (Option String)) (_header : String) : Option String :=
  match chain, uris with
  | .verified, [id] => id
  | _, _ => none

theorem exact (c : Chain) (us : List (Option String)) (header id : String) :
    identity c us header = some id ↔ c = .verified ∧ us = [some id] := by
  cases c <;> simp [identity]
  cases us with
  | nil => simp
  | cons a rest => cases rest <;> simp

theorem unauthenticated (us : List (Option String)) (h : String) :
    identity .absent us h = none ∧ identity .unverified us h = none := by
  exact ⟨rfl, rfl⟩

theorem ambiguous (a b : Option String) (rest : List (Option String)) (h : String) :
    identity .verified (a :: b :: rest) h = none := rfl

theorem header_independent (c : Chain) (us : List (Option String)) (a b : String) :
    identity c us a = identity c us b := rfl

inductive Decision where
  | unauthenticated | denied | allowed
  deriving DecidableEq

-- The product selects the operation's existing grant. No policy is inferred
-- from URI path components, other products or the network address.
def permit (id : Option String) (grant : List String) : Decision :=
  match id with
  | none => .unauthenticated
  | some caller => if caller ∈ grant then .allowed else .denied

theorem allowed_iff (id : Option String) (g : List String) :
    permit id g = .allowed ↔ ∃ caller, id = some caller ∧ caller ∈ g := by
  cases id <;> simp [permit]

theorem closed (id : Option String) : permit id [] ≠ .allowed := by
  cases id <;> simp [permit]

theorem direct_parity (id : String) (g : List String) (h : String) :
    permit (identity .verified [some id] h) g = permit (some id) g := rfl

example : permit (identity .verified [some "app"] "") ["app"] = .allowed := by decide
example : permit (identity .unverified [some "app"] "app") ["app"] = .unauthenticated := by decide
example : permit (identity .verified [some "other"] "app") ["app"] = .denied := by decide
end Authentication
