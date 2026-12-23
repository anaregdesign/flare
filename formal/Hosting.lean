import Authentication
import Configuration

/- WH-HOST-01..06. The host samples a stable environment, a verified TLS
   chain and observed worker/health results. File contents, scheduling,
   network and storage effects are tested separately. -/
namespace Hosting

open ServerConfig

def accepts (standalone : Bool) (ca cert : Slot) : Bool :=
  resolve .required ca == .explicit && (!standalone || resolve .required cert == .explicit)

theorem scope (s : Bool) (ca cert : Slot) :
    accepts s ca cert = true ↔ ca = .valid ∧ (s = false ∨ cert = .valid) := by
  cases s <;> cases ca <;> cases cert <;> decide

theorem direct_only (m : Mode) (seeds endpoint : Slot) :
    select .directOnly m seeds endpoint = .direct ↔
      (m = .direct ∨ m = .missing) ∧ seeds = .valid ∧ endpoint = .missing := by
  simp [direct_iff]

def trusted (modern verified product : Bool) : Bool := modern && verified && product

def caller (m v p : Bool) (names : List (Option String)) (header : String) :=
  Authentication.identity (if trusted m v p then .verified else .unverified) names header

theorem trust (m v p : Bool) (names : List (Option String)) (h id : String) :
    caller m v p names h = some id ↔
      m = true ∧ v = true ∧ p = true ∧ names = [some id] := by
  cases m <;> cases v <;> cases p <;> simp [caller, Authentication.exact, trusted]

inductive Pool where
  | pull | calls | settlements | operations
  deriving DecidableEq

def capacity : Pool → Nat
  | .pull | .calls => 32
  | .settlements => 16
  | .operations => 8

def reserve (p : Pool) (used : Nat) : Option Nat :=
  if used < capacity p then some (used + 1) else none

theorem bounded (p : Pool) (n k : Nat) (a : reserve p n = some k) :
    k ≤ capacity p ∧ k - 1 = n := by
  unfold reserve at a
  split at a
  · cases a
    omega
  · contradiction

theorem pressure :
    reserve .pull 32 = none ∧ reserve .settlements 15 = some 16 ∧
    reserve .operations 7 = some 8 ∧ reserve .calls 31 = some 32 := by decide

inductive Phase where
  | idle | running | draining | closed
  deriving DecidableEq

inductive Event where
  | start | exit | drain | close
  deriving DecidableEq

-- A rejected start leaves the current run untouched. An exit during
-- drain cannot restore the idle state. Close includes worker join.
def step : Phase → Event → Phase
  | _, .close | .closed, _ => .closed
  | _, .drain | .draining, _ => .draining
  | .idle, .start => .running
  | .running, .exit => .idle
  | p, _ => p

def ready (p : Phase) (same healthy within : Bool) : Bool :=
  p == .running && same && healthy && within

theorem readiness (p : Phase) (s h t : Bool) :
    ready p s h t = true ↔ p = .running ∧ s = true ∧ h = true ∧ t = true := by
  cases p <;> cases s <;> cases h <;> cases t <;> decide

def stopped (p : Phase) : Prop := p = .draining ∨ p = .closed

theorem preserved (p : Phase) (e : Event) (h : stopped p) : stopped (step p e) := by
  rcases h with rfl | rfl <;> cases e <;> simp [step, stopped]

theorem after_drain (p : Phase) (events : List Event) (h : stopped p) :
    stopped (events.foldl step p) := by
  induction events generalizing p with
  | nil => exact h
  | cons e es ih => exact ih _ (preserved p e h)

theorem closed (es : List Event) : es.foldl step .closed = .closed := by
  induction es with
  | nil => rfl
  | cons e es ih => cases e <;> exact ih

theorem progress :
    ready (step .idle .start) true true true = true ∧
    step .running .start = .running ∧ step .running .exit = .idle ∧
    step .idle .drain = .draining ∧ step .running .drain = .draining := by decide

-- WH-EVT-01. Positive Unix milliseconds. Zero denotes no pending deadline.
-- A signal can only shorten an existing wait. The remaining recovery
-- budget is monotonic, even if the wall clock moves backwards.
def earliest (a b : Nat) : Nat :=
  if a = 0 then b else if b = 0 then a else min a b

def waitMillis (now due budget : Nat) : Nat :=
  if due = 0 then budget else min (due - now) budget

def recovery (busy : Bool) : Nat := if busy then 1000 else 5000

theorem coalesce (now a b budget : Nat) :
    waitMillis now (earliest a b) budget =
    min (waitMillis now a budget) (waitMillis now b budget) := by
  unfold earliest waitMillis
  repeat' split
  all_goals omega

theorem recovery_bound (now due : Nat) (busy : Bool) :
    waitMillis now due (recovery busy) ≤ recovery busy ∧ recovery busy ≤ 5000 := by
  unfold waitMillis recovery
  repeat' split
  all_goals omega

theorem deadline_reached (now due budget : Nat) (h : 0 < budget) :
    waitMillis now due budget = 0 ↔ 0 < due ∧ due ≤ now := by
  unfold waitMillis
  split <;> omega

theorem no_postponement (now a b before after : Nat) (h : after ≤ before) :
    waitMillis now (earliest a b) after ≤ waitMillis now a before := by
  rw [coalesce]
  unfold waitMillis
  repeat' split
  all_goals omega

-- WH-EVT-02. Storage probes do not attest to any worker run.
def storageReady (phase : Phase) (healthy within : Bool) : Bool :=
  (phase == .idle || phase == .running) && healthy && within

theorem storage_readiness (p : Phase) (h t : Bool) :
    storageReady p h t = true ↔ ¬ stopped p ∧ h = true ∧ t = true := by
  cases p <;> cases h <;> cases t <;> simp [storageReady, stopped]

theorem drained_probes (p : Phase) (es : List Event) (hs : stopped p) (h t : Bool) :
    storageReady (es.foldl step p) h t = false := by
  have h' := after_drain p es hs
  cases h' with
  | inl e => simp [e, storageReady]
  | inr e => simp [e, storageReady]

theorem rpc_only :
    storageReady .idle true true = true ∧ ready .idle true true true = false := by decide

-- CAR-WORK-03 / WH-EVT-04. These are local admission decisions, not a
-- proof of Go scheduling, termination, transport, or external effects.
def pushCapacity (workers : Nat) : Nat := max 1 (workers - 1)

def acquirePush (workers used : Nat) : Option Nat :=
  if used < pushCapacity workers then some (used + 1) else none

theorem push_spare (workers used : Nat) (hw : 1 < workers)
    (hu : used ≤ pushCapacity workers) : used < workers := by
  unfold pushCapacity at hu
  omega

theorem push_restore (w used acquired : Nat)
    (h : acquirePush w used = some acquired) : acquired - 1 = used := by
  unfold acquirePush at h
  split at h
  · cases h
    omega
  · contradiction

def offerPush (w used attempts history : Nat) : Nat × Nat × Nat :=
  match acquirePush w used with
  | none => (used, attempts, history)
  | some held => (held, attempts + 1, history + 1)

theorem push_refused (w used attempts history : Nat)
    (h : acquirePush w used = none) :
    offerPush w used attempts history = (used, attempts, history) := by
  simp [offerPush, h]

theorem push_boundaries :
    pushCapacity 1 = 1 ∧ pushCapacity 2 = 1 ∧ pushCapacity 8 = 7 := by decide

def nativeAck (settled currentToken _permit : Bool) : Bool := settled && currentToken

theorem ack_independent (s t p : Bool) :
    nativeAck s t p = true ↔ s = true ∧ t = true := by
  simp [nativeAck]

def reusable (checks writes : Nat) (failed : Bool) : Bool :=
  checks == 1 && writes == 0 && !failed

theorem reusable_exact (c w : Nat) (f : Bool) :
    reusable c w f = true ↔ c = 1 ∧ w = 0 ∧ f = false := by
  simp [reusable, and_assoc]

-- Each prefix has its own pending hint and monotonic remaining cutoff.
def hintPrefix (due : Fin 8 → Nat) (index : Fin 8) (hint : Nat) : Fin 8 → Nat :=
  fun selected => if selected = index then earliest (due selected) hint else due selected

theorem hint_selected (due : Fin 8 → Nat) (index : Fin 8) (hint : Nat) :
    hintPrefix due index hint index = earliest (due index) hint := by
  simp [hintPrefix]

theorem hint_independent (due : Fin 8 → Nat) (index other : Fin 8) (hint : Nat)
    (h : other ≠ index) : hintPrefix due index hint other = due other := by
  simp [hintPrefix, h]

theorem prefix_no_postponement (due : Fin 8 → Nat) (index other : Fin 8)
    (now hint budget : Nat) :
    waitMillis now (hintPrefix due index hint other) budget ≤
      waitMillis now (due other) budget := by
  by_cases h : other = index
  · subst other
    rw [hint_selected]
    exact no_postponement now (due index) hint budget budget (Nat.le_refl budget)
  · simp [hint_independent due index other hint h]

def prefixPage (rows : List Nat) := rows.take 32

theorem prefix_bounded (rows : List Nat) : (prefixPage rows).length ≤ 32 := by
  simp only [prefixPage, List.length_take]
  exact Nat.min_le_left _ _

def rotatePrefix (index : Nat) := (index + 1) % 8

theorem rotation_bounded (index : Nat) : rotatePrefix index < 8 :=
  Nat.mod_lt _ (by decide)

end Hosting
