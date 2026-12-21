/- WH-NS-01..05. Names are sequences of Unicode scalars. Every accepted
   scalar is ASCII, so its encoded length is exactly one byte. A generation
   is an abstract history ID. Hitch serializes guarded writes. -/
namespace Whistle.Namespace

def wellFormed (s : List Char) : Bool :=
  match s with
  | [] => false
  | c :: cs => decide (97 ≤ c.toNat ∧ c.toNat ≤ 122) &&
      (cs.all fun d => decide ((97 ≤ d.toNat ∧ d.toNat ≤ 122) ∨
        (48 ≤ d.toNat ∧ d.toNat ≤ 57) ∨ d = '-')) && decide (cs.length < 56)

def key (s : List Char) := "whistle.".toList ++ s

theorem exact (c : Char) (cs : List Char) :
    wellFormed (c :: cs) = true ↔
      (97 ≤ c.toNat ∧ c.toNat ≤ 122) ∧
      (∀ d ∈ cs, (97 ≤ d.toNat ∧ d.toNat ≤ 122) ∨ (48 ≤ d.toNat ∧ d.toNat ≤ 57) ∨ d = '-') ∧
      (key (c :: cs)).length ≤ 64 := by
  simp [wellFormed, key, and_assoc]
  omega

theorem ascii (s : List Char) (h : wellFormed s = true) (d : Char) (hd : d ∈ s) :
    d.toNat < 128 := by
  cases s with
  | nil => contradiction
  | cons c cs =>
    obtain ⟨a, b, _⟩ := (exact c cs).mp h
    rcases List.mem_cons.mp hd with rfl | h'
    · omega
    rcases b d h' with i | i | rfl
    · omega
    · omega
    · decide

theorem injective (x y : List Char) : key x = key y ↔ x = y := by simp [key]

def resolve (allowed : List String) (name : String) : Option (List Char) :=
  if wellFormed name.toList && allowed.contains name then some (key name.toList) else none

theorem selected (allowed : List String) (name : String) (dest : List Char) :
    resolve allowed name = some dest ↔
    wellFormed name.toList = true ∧ name ∈ allowed ∧ key name.toList = dest := by
  simp [resolve, and_assoc]

structure Origin where
  name : String
  history : Nat
  deriving DecidableEq

-- Additional authorization, expiry and attempt checks belong to the broker.
def settle (here token : Origin) (confirmed : Bool) (next : Nat) :=
  if here = token ∧ confirmed then next + 1 else next

theorem advances (here token : Origin) (confirmed : Bool) (next : Nat) :
    settle here token confirmed next > next ↔
    here.name = token.name ∧ here.history = token.history ∧ confirmed = true := by
  cases here; cases token
  simp [settle, and_assoc]
  split <;> simp_all

-- This function models initialization at the guarded write's serialization
-- point. Recheck a racing winner before reusing a manifest.
def openHistory (stored : Option Nat) (empty compatible : Bool)
    (next settled candidate : Nat) : Option Nat :=
  match stored with
  | some existing => if compatible && decide (next ≤ settled) then some existing else none
  | none => if empty && decide (next = 0) && decide (settled = 0) then some candidate else none

theorem fresh (e p : Bool) (n s x : Nat) :
    openHistory none e p n s x = some x ↔ e = true ∧ n = 0 ∧ s = 0 := by
  simp [openHistory, and_assoc]

theorem reopen (e p : Bool) (n s x y z : Nat) :
    openHistory (some x) e p n s y = some z ↔
    p = true ∧ n ≤ s ∧ x = z := by
  simp [openHistory, and_assoc]

theorem winner (x y : Nat) :
    openHistory (openHistory none true true 0 0 x) false true 0 0 y = some x := by
  simp [openHistory]

example : resolve ["flint"] "flint" = some "whistle.flint".toList := by decide
example : resolve ["flint"] "preview" = none := by decide

end Whistle.Namespace
