namespace Whistle.DeliveryPolicy

/-!
Timing and retry decisions for one Subscription, in milliseconds. Each step
observes a guarded row and the effective clock. The receipt abstracts all
ownership and scope checks. Samples model arbitrary draws of jitter. The
model assumes checked arithmetic and a fixed policy during a cycle.
-/

structure Retry where
  attempts : Nat
  initial : Nat
  maximum : Nat
  multiplier : Nat
  jitter : Bool
  budget : 1 ≤ attempts ∧ attempts ≤ 32
  bounds : 1 ≤ initial ∧ initial ≤ maximum ∧ maximum ≤ 86400000
  factor : 1 ≤ multiplier ∧ multiplier ≤ 16

-- Index zero denotes the delay following the first failure.
def base (p : Retry) : Nat → Nat
  | 0 => p.initial
  | n + 1 => min p.maximum (base p n * p.multiplier)

theorem base_bounds (p : Retry) (n : Nat) :
    p.initial ≤ base p n ∧ base p n ≤ p.maximum := by
  induction n with
  | zero => exact ⟨Nat.le_refl _, p.bounds.2.1⟩
  | succ n ih =>
    have grow := Nat.le_mul_of_pos_right (base p n) p.factor.1
    rw [base]
    have := p.bounds
    omega

def delay (p : Retry) (n sample : Nat) : Nat :=
  let d := base p n
  let low := (d + 1) / 2
  if p.jitter then low + sample % (d - low + 1) else d

theorem delay_bounds (p : Retry) (n sample : Nat) :
    (base p n + 1) / 2 ≤ delay p n sample ∧ delay p n sample ≤ base p n ∧
    1 ≤ delay p n sample ∧ delay p n sample ≤ 86400000 := by
  have := p.bounds
  have hb := base_bounds p n
  have hm := Nat.mod_lt sample (show 0 < base p n - (base p n + 1) / 2 + 1 by omega)
  simp only [delay]
  split <;> omega

def defaults : Retry := ⟨5, 1000, 8000, 2, false, by decide, by decide, by decide⟩

theorem default_profile (sample : Nat) :
    defaults.attempts = 5 ∧ (List.range 4).map (fun n => delay defaults n sample) =
      [1000, 2000, 4000, 8000] := by
  exact ⟨rfl, rfl⟩

-- Zero is the wire sentinel for no TTL. Schedule covers admission.
abbrev Live (ttl now : Nat) := ttl = 0 ∨ now < ttl

def cap (ttl target : Nat) := if ttl = 0 then target else min ttl target

theorem capped (ttl target : Nat) :
    cap ttl target ≤ target ∧ (ttl ≠ 0 → cap ttl target ≤ ttl) := by
  unfold cap
  split <;> omega

inductive Phase
  | waiting (due : Nat)
  | held
  | ttlExpired
  deriving DecidableEq

-- The returned phase is persisted together with the closing record.
def failure (p : Retry) (ttl now attempt sample : Nat) : Phase :=
  if Live ttl now then
    if attempt < p.attempts then .waiting (cap ttl (now + delay p (attempt - 1) sample))
    else .held
  else .ttlExpired

def canReserve (p : Retry) (ttl now used : Nat) : Phase → Prop
  | .waiting due => due ≤ now ∧ used < p.attempts ∧ Live ttl now
  | _ => False

-- Observe a due head without modifying open DLQ entries.
def observe (ttl now : Nat) : Phase → Phase
  | .waiting due => if Live ttl now then .waiting due else .ttlExpired
  | x => x

def canRedrive (ttl now : Nat) (s : Phase) := s = .held ∧ Live ttl now

theorem retry_window (p : Retry) (ttl now attempt sample later : Nat)
    (ready : canReserve p ttl later attempt (failure p ttl now attempt sample)) :
    attempt < p.attempts ∧ now + delay p (attempt - 1) sample ≤ later ∧
    Live ttl later := by
  simp only [failure] at ready
  split at ready
  · split at ready
    · simp only [canReserve, cap, Live] at ready
      unfold Live
      split at ready <;> omega
    · exact False.elim ready
  · exact False.elim ready

theorem final_failure (p : Retry) (ttl now sample : Nat) (live : Live ttl now) :
    failure p ttl now p.attempts sample = .held ∧
    ∀ later, ¬canReserve p ttl later p.attempts .held := by
  simp [failure, live, canReserve]

theorem clipped_retry (p : Retry) (ttl now attempt sample : Nat)
    (before : now < ttl) (budget : attempt < p.attempts)
    (clipped : ttl ≤ now + delay p (attempt - 1) sample) :
    failure p ttl now attempt sample = .waiting ttl ∧
    (∀ t, ¬canReserve p ttl t attempt (.waiting ttl)) ∧
    observe ttl ttl (.waiting ttl) = .ttlExpired := by
  have nz : ttl ≠ 0 := by omega
  simp [failure, budget, Live, before, cap, nz, Nat.min_eq_left clipped, canReserve, observe]

theorem ttl_priority (p : Retry) (ttl now due attempt sample : Nat) (past : ¬Live ttl now) :
    failure p ttl now attempt sample = .ttlExpired ∧
    observe ttl now (.waiting due) = .ttlExpired ∧
    observe ttl now .held = .held ∧ ¬canRedrive ttl now .held := by
  simp [failure, past, observe, canRedrive]

theorem expiry_terminal (p : Retry) (ttl now used : Nat) :
    observe ttl now .ttlExpired = .ttlExpired ∧
    ¬canReserve p ttl now used .ttlExpired ∧ ¬canRedrive ttl now .ttlExpired := by
  simp [observe, canReserve, canRedrive]

structure Lease where
  receipt : Nat
  push : Bool
  reserved : Nat
  deadline : Nat
  deriving DecidableEq

def reserve (ttl now receipt : Nat) (push : Bool) : Lease :=
  ⟨receipt, push, now, cap ttl (now + 30000)⟩

def Bounded (ttl : Nat) (a : Lease) :=
  a.reserved < a.deadline ∧ a.deadline ≤ a.reserved + 300000 ∧
  (ttl ≠ 0 → a.deadline ≤ ttl)

theorem reservation_bound (ttl now receipt : Nat) (push : Bool) (live : Live ttl now) :
    Bounded ttl (reserve ttl now receipt push) ∧
    (reserve ttl now receipt push).deadline ≤ now + 30000 := by
  simp only [Bounded, reserve, cap]
  unfold Live at live
  split <;> omega

structure Request where
  receipt : Nat
  now : Nat
  target : Nat

-- This projection retains only durable state. A rejection and an unchanged
-- live deadline both leave the stored lease alone.
def extend (ttl : Nat) (a : Lease) (r : Request) : Lease :=
  if a.push = false ∧ r.receipt = a.receipt ∧ a.reserved ≤ r.now ∧ r.now < a.deadline ∧
      a.deadline < r.target ∧ r.target ≤ a.reserved + 300000 ∧
      (ttl ≠ 0 → r.target ≤ ttl)
  then { a with deadline := r.target } else a

theorem extension_trace (ttl : Nat) (a : Lease) (rs : List Request) (bound : Bounded ttl a) :
    let b := rs.foldl (extend ttl) a
    Bounded ttl b ∧ a.deadline ≤ b.deadline ∧ b.receipt = a.receipt ∧
      b.reserved = a.reserved ∧ b.push = a.push := by
  induction rs generalizing a with
  | nil => exact ⟨bound, Nat.le_refl _, rfl, rfl, rfl⟩
  | cons r rest ih =>
    have step : Bounded ttl (extend ttl a r) ∧ a.deadline ≤ (extend ttl a r).deadline ∧
        (extend ttl a r).receipt = a.receipt ∧ (extend ttl a r).reserved = a.reserved ∧
        (extend ttl a r).push = a.push := by
      unfold extend
      split
      · rename_i h
        obtain ⟨_, _, first, second, inc, maximum, expiry⟩ := h
        exact ⟨⟨by change a.reserved < r.target; omega, maximum, expiry⟩,
          Nat.le_of_lt inc, rfl, rfl, rfl⟩
      · exact ⟨bound, Nat.le_refl _, rfl, rfl, rfl⟩
    obtain ⟨safe, inc, same, start, mode⟩ := step
    obtain ⟨final, later, token, kept, kind⟩ := ih _ safe
    exact ⟨final, Nat.le_trans inc later, token.trans same, kept.trans start, kind.trans mode⟩

theorem authorized_extension (ttl : Nat) (a : Lease) (r : Request)
    (pull : a.push = false) (owner : r.receipt = a.receipt)
    (opened : a.reserved ≤ r.now) (live : r.now < a.deadline)
    (limit : r.target ≤ a.reserved + 300000) (expiry : ttl ≠ 0 → r.target ≤ ttl) :
    (extend ttl a r).deadline = max a.deadline r.target := by
  unfold extend
  split
  · change r.target = max a.deadline r.target
    omega
  · rename_i unchanged
    have covered : r.target ≤ a.deadline := Nat.le_of_not_gt fun h =>
      unchanged ⟨pull, owner, opened, live, h, limit, expiry⟩
    exact (Nat.max_eq_left covered).symm

theorem extension_idempotent (ttl : Nat) (a : Lease) (r : Request) :
    extend ttl (extend ttl a r) r = extend ttl a r := by
  unfold extend
  split <;> simp_all

theorem cannot_extend (ttl : Nat) (a : Lease) (r : Request)
    (invalid : a.push = true ∨ r.receipt ≠ a.receipt ∨ a.deadline ≤ r.now ∨
      a.reserved + 300000 < r.target ∨ (ttl ≠ 0 ∧ ttl < r.target)) :
    extend ttl a r = a := by
  unfold extend
  split
  · grind
  · rfl

def expiryDue (a : Lease) (token indexed now : Nat) :=
  token = a.receipt ∧ indexed = a.deadline ∧ a.deadline ≤ now

theorem stale_index (ttl : Nat) (a : Lease) (r : Request) (now : Nat)
    (renewed : extend ttl a r ≠ a) :
    ¬expiryDue (extend ttl a r) a.receipt a.deadline now := by
  unfold extend at *
  split at renewed
  · rename_i h
    rw [ite_eq_left h]
    exact fun due => (Nat.ne_of_lt h.2.2.2.2.1) due.2.1
  · contradiction

def pushDeadline (a : Lease) (sent timeout : Nat) := min a.deadline (sent + timeout)

def pushSuccess (a : Lease) (sent timeout response decision status : Nat) :=
  a.push = true ∧ a.reserved ≤ sent ∧ sent ≤ response ∧ response ≤ decision ∧
  200 ≤ status ∧ status < 300 ∧ response < pushDeadline a sent timeout ∧ decision < a.deadline

theorem push_windows (ttl : Nat) (a : Lease) (sent timeout response decision status : Nat)
    (bound : Bounded ttl a) (ok : pushSuccess a sent timeout response decision status) :
    response < sent + timeout ∧ response < a.deadline ∧ decision < a.deadline ∧
    Live ttl decision := by
  unfold pushSuccess pushDeadline at ok
  unfold Bounded at bound
  unfold Live
  omega

-- Carry the observation through every retry of a guarded settlement.
def responseTime (sent observed : Nat) := max sent observed
def decisionTime (floor sent observed now : Nat) :=
  max (max floor now) (responseTime sent observed)

theorem clock_order (floor sent observed now : Nat) :
    sent ≤ responseTime sent observed ∧
    responseTime sent observed ≤ decisionTime floor sent observed now ∧
    observed ≤ decisionTime floor sent observed now := by
  unfold decisionTime responseTime
  omega

theorem rollback_cannot_restore (ttl floor sent observed now : Nat)
    (elapsed : ¬Live ttl observed) :
    ¬Live ttl (decisionTime floor sent observed now) := by
  have h := (clock_order floor sent observed now).2.2
  unfold Live at *
  omega

end Whistle.DeliveryPolicy
