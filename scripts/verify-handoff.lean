import Handoff

open Whistle.Handoff

example (actions : List Action) :
    let r := actions.foldl step ⟨false, 0, false⟩
    r.issued = true → r.sealed = true ∧ r.active = 0 :=
  drained actions

example (g : Group) (e t : Nat) (h : g.epoch ≠ e) :
    release g e t = g :=
  stale g e t (.inr (.inl h))

example (g : Group) (e t : Nat) (changed : release g e t ≠ g) :
    (release g e t).epoch ≠ g.epoch :=
  fencedOpen g e t changed

example (g : Group) (e t : Nat) :
    (release g e t).next = g.next ∧ (release g e t).settled = g.settled ∧
      (release g e t).attempt = g.attempt :=
  unchanged g e t

example (enabled : Bool) (last e : Nat) :
    last < observe enabled last e ↔ enabled = true ∧ last < e :=
  trigger enabled last e

example (d b m : Bool) (e : Nat) :
    request d b m e = true ↔ d = true ∧ b = true ∧ m = true ∧ e > 0 :=
  Whistle.Handoff.exact d b m e

example (g : Group) (e t : Nat) (c : Bool) :
    eligible (if c then release g e t else g) t = true ↔
      g.untilMS ≤ t ∨ c = true ∧ g.ours = true ∧ g.epoch = e ∧ 0 < e ∧ e < 18446744073709551614 :=
  takeover g e t c

def main : IO Unit := do
  let epochs := [0, 1, 2, 18446744073709551615]
  for enabled in [false, true] do
    for last in epochs do
      for e in epochs do
        IO.println s!"observe\t{enabled}\t{last}\t{e}\t{observe enabled last e}"
  for budget in [false, true] do
    for mine in [false, true] do
      for e in epochs do
        IO.println s!"release\t{budget}\t{mine}\t{e}\t{request true budget mine e}"
  for attempt in [1, 2, 3] do
    for budget in [false, true] do
      for unavailable in [false, true] do
        for same in [false, true] do
          IO.println s!"retry\t{attempt}\t{budget}\t{unavailable}\t{same}\t{retry attempt budget unavailable same}"
