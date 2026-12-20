import Dispatch

namespace Whistle.Transport

/-!
A fixed cluster and one coordinator principal. Each subscription to an
unfiltered protected partition reads the same immutable log. The cursor is
the first offset outside the confirmed prefix. A receipt abstracts an opaque
Hitch token bound to the subscription, partition, owner, epoch and offset.
Store time is monotone. Times are in seconds and counters do not overflow.
-/

structure Cursor where
  next : Nat
  owner : Nat
  epoch : Nat
  expires : Nat
  pending : Bool
  lastAck : Option Nat

structure Receipt where
  group : Scope
  owner : Nat
  epoch : Nat
  offset : Nat
  deriving DecidableEq

def token (s : Cursor) (group : Scope) : Receipt :=
  ⟨group, s.owner, s.epoch, s.next⟩

-- Even an empty poll acquires ownership. At the half-lease boundary an
-- idle owner may renew. A pending delivery has a fixed ACK deadline.
def poll (s : Cursor) (tail now worker : Nat) : Cursor :=
  if now < s.expires then
    if worker = s.owner ∧ !s.pending then
      if s.next < tail then { s with pending := true, expires := now + 30 }
      else if s.expires ≤ now + 15 then { s with expires := now + 30 }
      else s
    else s
  else ⟨s.next, worker, s.epoch + 1, now + 30, decide (s.next < tail), none⟩

theorem idle_renewal (s : Cursor) (now : Nat) (idle : s.pending = false)
    (live : now < s.expires) (due : s.expires ≤ now + 15) :
    poll s s.next now s.owner = { s with expires := now + 30 } := by
  simp [poll, idle, live, due]

theorem fenced_competitor (s : Cursor) (tail now worker : Nat)
    (live : now < s.expires) (other : worker ≠ s.owner) :
    poll s tail now worker = s := by simp [poll, live, other]

def committed (s : Cursor) : Cursor :=
  { s with next := s.next + 1, pending := false, lastAck := some s.next }

-- none is rejection. Only a retry of the most recent ACK in this
-- assignment can succeed without consuming a pending event.
def ack (s : Cursor) (group : Scope) (now worker : Nat) (r : Receipt) : Option Cursor :=
  if now < s.expires ∧ worker = s.owner ∧ r.group = group ∧
      r.owner = worker ∧ r.epoch = s.epoch then
    if s.pending ∧ r.offset = s.next then some (committed s)
    else if s.lastAck = some r.offset then some s else none
  else none

theorem expired (s : Cursor) (g : Scope) (now w : Nat) (r : Receipt) (late : s.expires ≤ now) :
    ack s g now w r = none := by simp [ack, Nat.not_lt.mpr late]

theorem foreign_receipt (s : Cursor) (g : Scope) (now w : Nat) (r : Receipt)
    (wrong : r.group ≠ g ∨ r.owner ≠ w ∨ w ≠ s.owner ∨ r.epoch ≠ s.epoch) :
    ack s g now w r = none := by
  unfold ack
  split
  · rcases wrong with h|h|h|h <;> simp_all
  · rfl

theorem success_and_retry (s : Cursor) (g : Scope) (now : Nat) (live : now < s.expires)
    (pending : s.pending) :
    ack s g now s.owner (token s g) = some (committed s) ∧
    ack (committed s) g now s.owner (token s g) = some (committed s) := by
  simp [ack, token, pending, committed, live]

-- The ACK does not reset the lease. At the exact expiry even an identical
-- retry is rejected, unless an intervening poll renewed the assignment.
theorem last_ack_window (s : Cursor) (g : Scope) (now : Nat) (live : now < s.expires) :
    ack (committed s) g now s.owner (token s g) = some (committed s) ∧
    ack (committed s) g s.expires s.owner (token s g) = none := by
  simp [ack, committed, token, live]

theorem live_reconnect (s : Cursor) (tail now : Nat) (pending : s.pending)
    (live : now < s.expires) : poll s tail now s.owner = s := by
  simp [poll, pending, live]


-- Hitch transport is independent of public ACKs. Only a durable settlement
-- watermark, persisted with either success or the full DLQ disposition, grants
-- permission to retire an offset. It survives event history reclamation.
def retire (s : Cursor) (g : Scope) (now w : Nat) (r : Receipt) (watermark : Nat) : Cursor :=
  if s.next < watermark then (ack s g now w r).getD s else s

theorem no_early_ack (s : Cursor) (g : Scope) (now w : Nat) (r : Receipt)
    (watermark : Nat) (pending : watermark ≤ s.next) :
    retire s g now w r watermark = s := by simp [retire, Nat.not_lt.mpr pending]

theorem retire_head (s : Cursor) (g : Scope) (now watermark : Nat)
    (later : s.next < watermark) (live : now < s.expires) (pending : s.pending) :
    retire s g now s.owner (token s g) watermark = committed s := by
  simp [retire, later, (success_and_retry s g now live pending).1]

theorem only_settled_head_advances (s : Cursor) (g : Scope) (now w : Nat) (r : Receipt)
    (watermark : Nat) (moved : retire s g now w r watermark ≠ s) :
    s.next < watermark ∧ s.pending ∧ now < s.expires ∧ w = s.owner ∧
      r = token s g ∧ retire s g now w r watermark = committed s := by
  cases r
  unfold retire ack at moved ⊢
  split at moved <;> simp_all
  split at moved <;> simp_all
  split at moved
  · simp_all [token]
  · split at moved <;> simp_all

-- Reacquire an expired assignment at exactly the same pending offset. Once
-- the KV decision is durable the new owner can finish cleanup without another
-- invocation, even if the previous native token is no longer valid.
theorem resume_cleanup (s : Cursor) (g : Scope) (tail later worker : Nat)
    (available : s.next < tail) (expiredLease : s.expires ≤ later) :
    let fresh := poll s tail later worker
    fresh.next = s.next ∧ ack fresh g later worker (token s g) = none ∧
    (retire fresh g later worker (token fresh g) (s.next + 1)).next = s.next + 1 := by
  simp [poll, Nat.not_lt.mpr expiredLease, available, retire, ack, token, committed]

inductive Action where
  | receive (now worker : Nat)
  | cleanup (now worker : Nat) (receipt : Receipt) (watermark : Nat)

def step (tail : Nat) (g : Scope) (s : Cursor) : Action → Cursor
  | .receive now w => poll s tail now w
  | .cleanup now w r watermark => retire s g now w r watermark

def Safe (s : Cursor) (tail : Nat) : Prop :=
  s.next ≤ tail ∧ (s.pending → s.next < tail) ∧
    (∀ k, s.lastAck = some k → k + 1 = s.next)

theorem fresh_group (tail : Nat) : Safe ⟨0, 0, 0, 0, false, none⟩ tail := by simp [Safe]

theorem extend_log (s : Cursor) (tail more : Nat) (safe : Safe s tail) :
    Safe s (tail + more) := by unfold Safe at *; grind

theorem step_safe (tail : Nat) (g : Scope) (s : Cursor) (a : Action) (safe : Safe s tail) :
    let t := step tail g s a
    Safe t tail ∧ s.next ≤ t.next ∧ t.next ≤ s.next + 1 := by
  cases a with
  | receive now w =>
    simp only [step, poll]
    repeat' split
    all_goals simp_all [Safe] <;> omega
  | cleanup now w r result =>
    simp only [step]
    by_cases same : retire s g now w r result = s
    · simp [same, safe]
    obtain ⟨_, pending, _, _, _, advanced⟩ := only_settled_head_advances s g now w r result same
    simp [advanced, committed, Safe]
    exact safe.2.1 pending

theorem trace_safe (tail : Nat) (g : Scope) (s : Cursor) (actions : List Action) (safe : Safe s tail) :
    Safe (actions.foldl (step tail g) s) tail ∧
      s.next ≤ (actions.foldl (step tail g) s).next := by
  induction actions generalizing s with
  | nil => exact ⟨safe, Nat.le_refl _⟩
  | cons a rest ih =>
    obtain ⟨valid, progress, _⟩ := step_safe tail g s a safe
    obtain ⟨final, more⟩ := ih _ valid
    exact ⟨final, Nat.le_trans progress more⟩

def runGroup (groups : Scope → Cursor) (tail : Nat) (g : Scope) (actions : List Action) : Scope → Cursor :=
  fun i => if i = g then actions.foldl (step tail g) (groups i) else groups i

theorem group_isolation (groups : Scope → Cursor) (tail : Nat) (g other : Scope) (actions : List Action)
    (different : other ≠ g) : runGroup groups tail g actions other = groups other := by
  simp [runGroup, different]

end Whistle.Transport
