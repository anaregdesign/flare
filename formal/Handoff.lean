import Std

namespace Whistle.Handoff

-- WH-HO-01. Admission and the completion of admitted steps are independent.
structure Run where
  sealed : Bool
  active : Nat
  issued : Bool

inductive Action where
  | start | finish | seal | issue
  deriving DecidableEq

def joined (r : Run) := r.sealed && r.active == 0

def step (r : Run) : Action → Run
  | .start => if r.sealed then r else { r with active := r.active + 1 }
  | .finish => { r with active := r.active - 1 }
  | .seal => { r with sealed := true }
  | .issue => if joined r then { r with issued := true } else r

def safe (r : Run) : Prop := r.issued = true → r.sealed = true ∧ r.active = 0

theorem preserved (r : Run) (a : Action) (h : safe r) : safe (step r a) := by
  cases r with
  | mk s n i =>
    cases a <;> cases s <;> cases i <;> simp [safe, step, joined] at h ⊢ <;>
      grind

theorem drained (actions : List Action) :
    safe (actions.foldl step ⟨false, 0, false⟩) := by
  suffices ∀ r : Run, safe r → safe (actions.foldl step r) from
    this _ (by simp [safe])
  induction actions with
  | nil => exact fun _ h => h
  | cons a _ ih => exact fun r h => ih _ (preserved r a h)

example : ([Action.start, .seal, .finish, .issue].foldl step ⟨false, 0, false⟩).issued = true := by decide
example : ([Action.start, .seal, .issue].foldl step ⟨false, 0, false⟩).issued = false := by decide

-- WH-HO-02. Inspection and the conditional Store commit are separate steps.
-- Scope, principal, generation and incarnation are fixed for this object.
def request (done budget mine : Bool) (epoch : Nat) : Bool :=
  done && budget && mine && epoch != 0

theorem exact (d b m : Bool) (e : Nat) :
    request d b m e = true ↔ d = true ∧ b = true ∧ m = true ∧ e > 0 := by
  simp [request, and_assoc, Nat.pos_iff_ne_zero]

structure Group where
  ours : Bool
  epoch : Nat
  untilMS : Nat
  next : Nat
  settled : Nat
  attempt : Option Nat
  deriving DecidableEq

def release (g : Group) (observed now : Nat) : Group :=
  if g.ours && observed != 0 && observed == g.epoch &&
      now < g.untilMS && g.epoch < 18446744073709551614 then
    { g with ours := false, epoch := g.epoch + 1, untilMS := 0 }
  else g

theorem stale (g : Group) (e t : Nat)
    (h : g.ours = false ∨ g.epoch ≠ e ∨ g.untilMS ≤ t) : release g e t = g := by
  unfold release
  split
  · simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at *
    grind
  · rfl

-- A delayed initial Subscribe pinned to the pre-release observation
-- cannot acquire again after the release commits.
theorem fencedOpen (g : Group) (e t : Nat) (commit : release g e t ≠ g) :
    (release g e t).epoch ≠ g.epoch := by
  unfold release at *
  split <;> simp_all

theorem unchanged (g : Group) (e t : Nat) :
    let h := release g e t
    h.next = g.next ∧ h.settled = g.settled ∧ h.attempt = g.attempt := by
  unfold release
  split <;> simp

-- WH-MANY-04 and WH-HO-02. Attempt numbers are one-based. A new
-- inspection checks the original identity and cannot supply a new pin.
def retry (attempt : Nat) (budget unavailable same : Bool) : Bool :=
  decide (attempt < 3) && budget && unavailable && same

theorem retry_exact (n : Nat) (b u s : Bool) :
    retry n b u s = true ↔ n < 3 ∧ b = true ∧ u = true ∧ s = true := by
  simp [retry, and_assoc]

-- Even if a confirmation races an earlier successful commit, a delayed
-- identical request is stale.
theorem retry_committed (g : Group) (e t later : Nat) (h : release g e t ≠ g) :
    release (release g e t) e later = release g e t := by
  apply stale
  left
  unfold release at *
  split <;> simp_all

-- WH-HO-03. A waiter needs a fresh observation, even after a wake.
-- A missing commit models a crash or failed attempt. A lost reply can
-- also accompany a committed release.
def eligible (g : Group) (now : Nat) : Bool := decide (g.untilMS ≤ now)

theorem takeover (g : Group) (e t : Nat) (committed : Bool) :
    eligible (if committed then release g e t else g) t = true ↔
      g.untilMS ≤ t ∨ committed = true ∧ g.ours = true ∧ g.epoch = e ∧
        0 < e ∧ e < 18446744073709551614 := by
  cases committed <;> simp [eligible, release]
  split <;> simp_all <;> grind

-- WH-HO-04. The greatest epoch retained for one enabled source.
def observe (enabled : Bool) (last epoch : Nat) :=
  if enabled then max last epoch else last

theorem trigger (enabled : Bool) (last epoch : Nat) :
    last < observe enabled last epoch ↔ enabled = true ∧ last < epoch := by
  cases enabled <;> simp [observe] <;> omega

theorem coalesce (enabled : Bool) (last x y : Nat) :
    observe enabled (observe enabled last x) y = observe enabled last (max x y) := by
  cases enabled <;> simp [observe, Nat.max_assoc]

end Whistle.Handoff
