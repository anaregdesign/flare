import Namespace

open Whistle.Namespace

example (x y : List Char) : key x = key y ↔ x = y := injective x y
example (n s x y z : Nat) (e p : Bool) :
    openHistory (some x) e p n s y = some z ↔
      p = true ∧ n ≤ s ∧ x = z := reopen e p n s x y z
example (a b : Origin) (confirmed : Bool) (next : Nat) :
    settle a b confirmed next > next ↔
    a.name = b.name ∧ a.history = b.history ∧ confirmed = true :=
  advances a b confirmed next

def names : IO Unit := do
  let names := ["", "flint", "preview", "a-b", "a0", "a-", "A", "a.b", "a_b", " ",
    "a ", "0", "é", "-a", "whistle.test", String.ofList (List.replicate 56 'a'),
    String.ofList (List.replicate 57 'a')]
  for name in names do
    IO.println s!"name\t{name}\t{wellFormed name.toList}\t{(resolve ["flint", "preview"] name).isSome}"

def history : IO Unit := do
  for stored in [false, true] do
    for empty in [false, true] do
      for compatible in [false, true] do
        for next in [0, 1] do
          for settled in [0, 1] do
            let h := if stored then some 1 else none
            let accepted := (openHistory h empty compatible next settled 2).isSome
            IO.println s!"open\t{stored}\t{empty}\t{compatible}\t{next}\t{settled}\t{accepted}"
  for sameName in [false, true] do
    for sameHistory in [false, true] do
      for confirmed in [false, true] do
        let token : Origin := ⟨if sameName then "flint" else "other", if sameHistory then 1 else 2⟩
        let advanced := decide (settle ⟨"flint", 1⟩ token confirmed 0 > 0)
        IO.println s!"settle\t{sameName}\t{sameHistory}\t{confirmed}\t{advanced}"

def main (args : List String) : IO Unit :=
  if args == ["history"] then history else names
