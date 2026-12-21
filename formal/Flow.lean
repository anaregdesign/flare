namespace Whistle.Flow

/-!
Projection of successful guarded transactions for one Subscription, including
both lanes and all partitions. Times are Unix milliseconds. Attempt IDs stand
for complete delivery identities. A reservation candidate has passed the
lane and retry due time checks. Settlement.checkIdle also models expiry of
a waiting head before its retry due time on the lifecycle clock. Only the
matching active lifecycle can commit a close. A failed guard requires a fresh decision. The observed clock may go backwards.

The active list names the lifecycle rows counted by the shared counter. The
list of starts is proof history. Neither list is stored in the flow row.
Authentication supplies an authorized operator or no grant on every call.
-/

structure Limits where
  capacity : Nat
  interval : Nat

structure Request where
  actor : Nat
  operation : Nat
  expected : Nat
  paused : Bool
  deriving DecidableEq

structure Receipt where
  request : Request
  revision : Nat
  recorded : Nat
  deriving DecidableEq

structure Control where
  paused : Bool
  revision : Nat
  audit : List Receipt
  deriving DecidableEq

inductive Reply
  | denied | conflict | stale | saved (result : Receipt)
  deriving DecidableEq

def lookup (c : Control) (id : Nat) : Option Receipt :=
  c.audit.find? (fun r => r.request.operation == id)

def setPaused (c : Control) (authorized : Bool) (q : Request) (now : Nat) :
    Control × Reply :=
  if authorized then
    match lookup c q.operation with
    | some r => (c, if r.request = q then .saved r else .conflict)
    | none =>
      if c.revision = q.expected then
        let r := Receipt.mk q (c.revision + 1) now
        (⟨q.paused, r.revision, (r :: c.audit).take 64⟩, .saved r)
      else (c, .stale)
  else (c, .denied)

theorem reauthorize (c : Control) (q : Request) (now : Nat) :
    setPaused c false q now = (c, .denied) := rfl

theorem retained_replay (c : Control) (r : Receipt) (now : Nat)
    (live : lookup c r.request.operation = some r) :
    setPaused c true r.request now = (c, .saved r) := by
  simp [setPaused, live]

theorem conflicting_operation (c : Control) (q : Request) (r : Receipt) (now : Nat)
    (live : lookup c q.operation = some r) (changed : r.request ≠ q) :
    setPaused c true q now = (c, .conflict) := by
  simp [setPaused, live, changed]

theorem stale_revision (c : Control) (q : Request) (now : Nat)
    (old : c.revision ≠ q.expected) : (setPaused c true q now).1 = c := by
  simp only [setPaused, ↓reduceIte]
  split <;> simp [old]

theorem committed_control (c : Control) (q : Request) (now later : Nat)
    (fresh : lookup c q.operation = none) (cas : c.revision = q.expected) :
    let (c', reply) := setPaused c true q now
    c'.paused = q.paused ∧ c'.revision = c.revision + 1 ∧
    c'.audit = ⟨q, c.revision + 1, now⟩ :: c.audit.take 63 ∧
    setPaused c' true q later = (c', reply) := by
  simp only [setPaused, fresh, cas, ↓reduceIte, List.take_succ_cons]
  simp [lookup]

theorem bounded_audit (c : Control) (auth : Bool) (q : Request) (now : Nat)
    (bound : c.audit.length ≤ 64) :
    (setPaused c auth q now).1.audit.length ≤ 64 := by
  unfold setPaused
  split
  · split
    · exact bound
    · split
      · exact List.length_take_le _ _
      · exact bound
  · exact bound

def UniqueAudit (c : Control) : Prop :=
  (c.audit.map (fun r => r.request.operation)).Nodup

theorem unique_operations (c : Control) (auth : Bool) (q : Request) (now : Nat)
    (unique : UniqueAudit c) : UniqueAudit (setPaused c auth q now).1 := by
  unfold setPaused
  split
  · split
    · exact unique
    · rename_i fresh
      split
      · simp only [UniqueAudit, List.map_take, List.map_cons]
        apply List.Nodup.sublist (List.take_sublist _ _)
        refine List.nodup_cons.mpr ⟨?_, unique⟩
        intro used
        obtain ⟨r, saved, same⟩ := List.mem_map.mp used
        exact (List.find?_eq_none.mp fresh r saved) (by simp [same])
      · exact unique
  · exact unique

structure State where
  control : Control
  active : List Nat
  clock : Nat
  nextAllowed : Nat
  starts : List Nat
  deriving DecidableEq

def initial : State := ⟨⟨false, 0, []⟩, [], 0, 0, []⟩

def reserve (p : Limits) (s : State) (id now ttl : Nat) : State :=
  let t := max s.clock now
  if s.control.paused = false ∧ (ttl = 0 ∨ t < ttl) ∧
      (p.capacity = 0 ∨ s.active.length < p.capacity) ∧
      s.nextAllowed ≤ t ∧ id ∉ s.active then
    { s with active := id :: s.active, clock := t, starts := t :: s.starts,
             nextAllowed := if p.interval = 0 then 0 else t + p.interval }
  else s

def close (s : State) (id : Nat) : State :=
  { s with active := s.active.erase id }

inductive Action
  | reserve (id now ttl : Nat)
  | close (id : Nat)
  | extend
  | control (authorized : Bool) (request : Request) (now : Nat)

def step (p : Limits) (s : State) : Action → State
  | .reserve id now ttl => reserve p s id now ttl
  | .close id => close s id
  | .extend => s
  | .control auth q now => { s with control := (setPaused s.control auth q now).1 }

theorem paused_blocks (p : Limits) (s : State) (id now ttl : Nat)
    (stop : s.control.paused = true) : reserve p s id now ttl = s := by
  simp [reserve, stop]

theorem expired_blocks (p : Limits) (s : State) (id now ttl : Nat)
    (set : ttl ≠ 0) (late : ttl ≤ max s.clock now) : reserve p s id now ttl = s := by
  simp [reserve, set, Nat.not_lt.mpr late]

theorem due_grant (p : Limits) (s : State) (id now ttl : Nat)
    (openGate : s.control.paused = false) (live : ttl = 0 ∨ max s.clock now < ttl)
    (space : p.capacity = 0 ∨ s.active.length < p.capacity)
    (due : s.nextAllowed ≤ max s.clock now) (fresh : id ∉ s.active)
    (throttled : p.interval ≠ 0) :
    let s' := reserve p s id now ttl
    s'.active = id :: s.active ∧ s'.nextAllowed = max s.clock now + p.interval := by
  simp [reserve, openGate, live, space, due, fresh, throttled]

theorem stale_close (s : State) (id : Nat) (absent : id ∉ s.active) :
    close s id = s := by
  simp [close, List.erase_of_not_mem absent]

theorem one_release (s : State) (id : Nat) (unique : s.active.Nodup)
    (live : id ∈ s.active) :
    (close s id).active.length = s.active.length - 1 ∧
    close (close s id) id = close s id := by
  simp [close, List.length_erase_of_mem live,
    List.erase_of_not_mem (List.Nodup.not_mem_erase (a := id) unique)]

theorem control_preserves_work (p : Limits) (s : State) (auth : Bool)
    (q : Request) (now : Nat) :
    let result := step p s (.control auth q now)
    result.active = s.active ∧ result.clock = s.clock ∧
      result.nextAllowed = s.nextAllowed := by
  exact ⟨rfl, rfl, rfl⟩

def Safe (p : Limits) (s : State) : Prop :=
  (s.control.audit.length ≤ 64 ∧ UniqueAudit s.control) ∧ s.active.Nodup ∧
  (p.capacity = 0 ∨ s.active.length ≤ p.capacity) ∧
  (∀ t ∈ s.starts, t ≤ s.clock ∧ (p.interval = 0 ∨ t + p.interval ≤ s.nextAllowed)) ∧
  s.starts.Pairwise (fun newer older => older + p.interval ≤ newer)

theorem reserve_safe (p : Limits) (s : State) (id now ttl : Nat)
    (safe : Safe p s) : Safe p (reserve p s id now ttl) := by
  simp only [reserve]
  split
  · rename_i gate
    obtain ⟨_, _, cap, due, fresh⟩ := gate
    obtain ⟨audit, unique, _, prior, spacing⟩ := safe
    have spaced : ∀ t ∈ s.starts, t + p.interval ≤ max s.clock now := by
      intro t ht
      obtain ⟨clock, next⟩ := prior t ht
      omega
    refine ⟨audit, List.nodup_cons.mpr ⟨fresh, unique⟩, ?_, ?_,
      List.pairwise_cons.mpr ⟨spaced, spacing⟩⟩
    · simp only [List.length_cons]
      omega
    · intro t ht
      rcases List.mem_cons.mp ht with rfl | earlier
      · by_cases disabled : p.interval = 0 <;> simp [disabled]
      · have h := spaced t earlier
        simp only
        split <;> omega
  · exact safe

theorem step_safe (p : Limits) (s : State) (cmd : Action) (safe : Safe p s) :
    Safe p (step p s cmd) := by
  cases cmd with
  | reserve id now ttl => exact reserve_safe p s id now ttl safe
  | extend => exact safe
  | close id =>
    obtain ⟨audit, unique, cap, prior, spacing⟩ := safe
    exact ⟨audit, unique.erase id,
      cap.imp_right (fun h => Nat.le_trans List.length_erase_le h), prior, spacing⟩
  | control auth q now =>
    exact ⟨⟨bounded_audit _ _ _ _ safe.1.1, unique_operations _ _ _ _ safe.1.2⟩, safe.2⟩

theorem trace_safe (p : Limits) (cmds : List Action) :
    Safe p (cmds.foldl (step p) initial) := by
  suffices ∀ s, Safe p s → Safe p (cmds.foldl (step p) s) by
    exact this initial (by simp [Safe, initial, UniqueAudit])
  induction cmds with
  | nil => exact fun _ h => h
  | cons c _ ih => exact fun s h => ih _ (step_safe p s c h)

-- Audit time cannot regress or change eligibility for a new reservation.
theorem audit_clock (p : Limits) (s : State) (q : Request) (last now : Nat)
    (fresh : lookup s.control q.operation = none)
    (cas : s.control.revision = q.expected) :
    let t := max (max now s.clock) last
    let next := step p s (.control true q t)
    last ≤ t ∧ s.clock ≤ t ∧ next.clock = s.clock ∧
      next.nextAllowed = s.nextAllowed ∧
      next.control.audit.head? = some ⟨q, s.control.revision + 1, t⟩ := by
  simp [step, setPaused, fresh, cas]
  <;> omega

end Whistle.Flow
