import Std

namespace Whistle.Receiver

-- WH-MANY-01. Count both source and private lanes in each Namespace.
def admissible (size : Nat) : Bool := decide (size != 0 && size ≤ 8192)

theorem exact (size : Nat) : admissible size = true ↔ 0 < size ∧ size ≤ 8192 := by
  simp [admissible, Nat.pos_iff_ne_zero]

theorem capacity (n : Nat) (h : 0 < n) (limit : n ≤ 32) :
    admissible (n * 256) = true := by
  rw [exact]
  omega

-- WH-MANY-02 and WH-MANY-04. The adapter validates event shape and
-- bounds before reporting data. A member error carries no credit.
inductive Kind where
  | empty | data | fenced | failure
  deriving DecidableEq, Repr

inductive Action where
  | reject | release | bind | park | refresh | stop
  deriving DecidableEq, Repr

def react (size index : Nat) (kind : Kind) (busy : Bool) : Action :=
  if index ≥ size then .reject else
  match kind with
  | .failure => .stop
  | .fenced => .refresh
  | .empty => .release
  | .data => if busy then .park else .bind

theorem bind_iff (n i : Nat) (k : Kind) (busy : Bool) :
    react n i k busy = .bind ↔ i < n ∧ k = .data ∧ busy = false := by
  cases k <;> cases busy <;> simp [react, Nat.not_le] <;> grind

theorem blocked (n i : Nat) (h : i < n) :
    react n i .data true = .park ∧ react n i .empty true = .release ∧
    react n i .fenced true = .refresh := by
  simp [react, Nat.not_le.mpr h]

-- WH-MANY-03. One handoff of body ownership at a time. An outstanding
-- head retains metadata only, independent of the body credit.
inductive Slot where
  | free | body | parked
  deriving DecidableEq

inductive Event where
  | receive | release | park | resume
  deriving DecidableEq

def move (s : Slot) (e : Event) : Slot :=
  match s, e with
  | .free, .receive => .body
  | .body, .release => .free
  | .body, .park => .parked
  | .parked, .resume => .free
  | s, _ => s

-- While one bind holds its body, another member may independently
-- receive, bind and park. This is an isolation property, not a scheduler.
def applyAt (states : Nat → Slot) (i : Nat) (e : Event) : Nat → Slot :=
  fun k => if k = i then move (states i) e else states k

theorem independent (states : Nat → Slot) (i j : Nat) (e : Event) (h : j ≠ i) :
    applyAt states i e j = states j ∧ applyAt states i e i = move (states i) e := by
  simp [applyAt, h]

def credit (s : Slot) : Nat := if s = .body then 1 else 0

theorem returned : credit (move .body .park) = 0 ∧ credit (move .body .release) = 0 ∧
    move .parked .receive = .parked ∧ move .parked .resume = .free := by decide

theorem parked_until_resume (events : List Event) (h : Event.resume ∉ events) :
    events.foldl move .parked = .parked := by
  induction events with
  | nil => rfl
  | cons e es ih =>
    cases e <;> simp [move] at h ⊢ <;> exact ih h

-- Parked members may vastly outnumber the set's frame credits.
theorem parked_free (count : Nat) (slots : List Slot) :
    ((List.replicate count Slot.parked ++ slots).map credit).sum =
    (slots.map credit).sum := by
  induction count with
  | zero => simp
  | succ n ih =>
    rw [List.replicate_succ, List.cons_append, List.map_cons, List.sum_cons, ih]
    simp [credit]

theorem spare (count : Nat) (slots : List Slot) (h : slots.length < 8) :
    ((List.replicate count Slot.parked ++ slots).map credit).sum < 8 := by
  rw [parked_free]
  suffices ∀ xs : List Slot, (xs.map credit).sum ≤ xs.length by
    have := this slots
    omega
  intro xs
  induction xs with
  | nil => simp
  | cons x xs ih =>
    cases x <;> simp [credit] at * <;> omega

theorem bytes (frames : Nat) (h : frames ≤ 8) : frames * 328192 ≤ 4 * 1024 * 1024 := by omega

-- One event, one frame and the largest member must fit per Store
-- destination. The SDK computes the actual route plan on activation.
theorem route_limit (routes : Nat) :
    routes ≤ 8 ∧ routes * 328192 ≤ 4 * 1024 * 1024 ↔ routes ≤ 8 := by
  constructor
  · exact And.left
  · exact fun h => ⟨h, bytes routes h⟩

end Whistle.Receiver
