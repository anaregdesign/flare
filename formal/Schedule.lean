namespace Whistle.Schedule

/-!
One producer key and then one immutable publication ID, in UTC Unix
milliseconds. Each transition models one committed, revision-guarded decision.
The caller validates signed ranges, producer scope and Message serialization.
The digest covers both bounds. Publication.lean covers serial allocation and
replacement of a dedup slot. A different publication has a different schedule.
-/

structure Bounds where
  start : Nat
  stop : Nat

structure Slot where
  id : Nat
  digest : Nat
  dedupEnd : Nat

-- Advance the persisted bucket floor only on first observing expiry.
def lookup (floor now : Nat) (e : Slot) : Nat × Option Nat :=
  if max floor now < e.dedupEnd then (floor, some e.id)
  else (if floor < e.dedupEnd then now else floor, none)

theorem lookup_live (floor now : Nat) (e : Slot) (live : max floor now < e.dedupEnd) :
    lookup floor now e = (floor, some e.id) := by
  simp [lookup, live]

theorem lookup_rollback (floor now later : Nat) (e : Slot)
    (ended : e.dedupEnd ≤ max floor now) :
    let result := lookup floor now e
    result.2 = none ∧ lookup result.1 later e = result := by
  by_cases h : floor < e.dedupEnd
  · have after : e.dedupEnd ≤ now := by omega
    simp [lookup, Nat.not_lt.mpr ended, h, Nat.not_lt.mpr after,
      show e.dedupEnd ≤ max now later from by omega]
  · simp [lookup, Nat.not_lt.mpr ended, h, show e.dedupEnd ≤ max floor later from by omega]

inductive Admission where
  | duplicate (id : Nat)
  | conflict
  | invalid
  | staged
  | released

-- 'now' includes the saved bucket floor. A live dedup decision takes
-- precedence over a subsequent TTL cutoff for an identical request.
def admitMessage (slot : Option Slot) (b : Bounds) (now digest : Nat) : Admission :=
  match slot.filter (fun e => now < e.dedupEnd) with
  | some e => if e.digest = digest then .duplicate e.id else .conflict
  | none =>
    if b.stop ≠ 0 ∧ b.stop ≤ max b.start now then .invalid
    else if now < b.start then .staged else .released

theorem replay (e : Slot) (b : Bounds) (now : Nat) (live : now < e.dedupEnd) :
    admitMessage (some e) b now e.digest = .duplicate e.id := by
  simp [admitMessage, Option.filter, live]

theorem conflict (e : Slot) (b : Bounds) (now other : Nat)
    (live : now < e.dedupEnd) (different : e.digest ≠ other) :
    admitMessage (some e) b now other = .conflict := by
  simp [admitMessage, Option.filter, live, different]

theorem expired_slot (e : Slot) (b : Bounds) (now digest : Nat) (ended : e.dedupEnd ≤ now) :
    admitMessage (some e) b now digest = admitMessage none b now digest := by
  simp [admitMessage, Option.filter, Nat.not_lt.mpr ended]

theorem reject_elapsed_or_empty (b : Bounds) (now digest : Nat) (set : b.stop ≠ 0)
    (ended : b.stop ≤ now ∨ b.stop ≤ b.start) :
    admitMessage none b now digest = .invalid := by
  simp [admitMessage, set, show b.stop ≤ max b.start now from by omega]

theorem valid_admission (b : Bounds) (now digest : Nat)
    (valid : b.stop = 0 ∨ max b.start now < b.stop) :
    admitMessage none b now digest = if now < b.start then .staged else .released := by
  have ok : ¬ (b.stop ≠ 0 ∧ b.stop ≤ max b.start now) := by omega
  simp [admitMessage, ok]

inductive Phase where
  | staged
  | released
  | canceled (atMs : Nat)
  | ttlExpired (atMs : Nat)
  | gone
  deriving DecidableEq

inductive Action where
  | sweep
  | cancel
  | inspect
  deriving DecidableEq

def retention : Nat := 30 * 24 * 60 * 60 * 1000

-- Only staged owns the body and due index. Only the transition from staged
-- to released emits a Hitch Publication. Release passes responsibility for
-- expiry to the delivery lifecycle. Gone models removal of the descriptor.
def step (b : Bounds) (p : Phase) (op : Action × Nat) : Phase :=
  let (a, now) := op
  match p with
  | .staged =>
    if b.stop ≠ 0 ∧ b.stop ≤ now then .ttlExpired now
    else if a = .cancel then .canceled now
    else if a = .sweep ∧ b.start ≤ now then .released
    else .staged
  | .canceled t | .ttlExpired t => if t + retention ≤ now then .gone else p
  | .released | .gone => p

theorem release_iff (b : Bounds) (a : Action) (now : Nat) :
    step b .staged (a, now) = .released ↔
      a = .sweep ∧ b.start ≤ now ∧ (b.stop = 0 ∨ now < b.stop) := by
  cases a <;> simp [step] <;> split <;> simp <;> omega

theorem expiry_wins (b : Bounds) (a : Action) (now : Nat)
    (set : b.stop ≠ 0) (ended : b.stop ≤ now) :
    step b .staged (a, now) = .ttlExpired now := by
  simp [step, set, ended]

theorem cancel_replay (b : Bounds) (now later : Nat)
    (live : b.stop = 0 ∨ now < b.stop) (retained : later < now + retention) :
    let canceled := step b .staged (.cancel, now)
    canceled = .canceled now ∧ step b canceled (.cancel, later) = canceled := by
  have ok : ¬ (b.stop ≠ 0 ∧ b.stop ≤ now) := by omega
  simp [step, ok, Nat.not_le.mpr retained]

theorem release_final (b : Bounds) (ops : List (Action × Nat)) :
    ops.foldl (step b) .released = .released := by
  induction ops with
  | nil => rfl
  | cons op rest ih => simpa [step] using ih

-- Even a sweep racing with cancellation or a clock rollback after GC
-- cannot publish a terminal entry. This quantifies over arbitrary traces.
theorem terminal_safe (b : Bounds) (ops : List (Action × Nat)) (p : Phase)
    (done : p ≠ .staged ∧ p ≠ .released) :
    let final := ops.foldl (step b) p
    final = p ∨ final = .gone := by
  induction ops generalizing p with
  | nil => simp
  | cons op rest ih =>
    have stay : step b p op = p ∨ step b p op = .gone := by
      cases p <;> simp_all [step] <;> omega
    simp only [List.foldl_cons]
    rcases stay with same | gone
    · rw [same]; exact ih p done
    · rw [gone]; exact Or.inr ((ih .gone (by simp)).elim id id)

theorem retention_boundary (b : Bounds) (t later : Nat) (a : Action) :
    step b (.canceled t) (a, t + retention) = .gone ∧
    step b (.ttlExpired t) (a, t + retention) = .gone ∧
    step b .gone (a, later) = .gone := by
  simp [step]

end Whistle.Schedule
