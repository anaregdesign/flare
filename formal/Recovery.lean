import Publication

namespace Whistle.Recovery

/-!
Projection of serialized Whistle transactions onto one (publication, subscription).
The immutable origin describes the original transport, regardless of how many
times the operator redrives. Payload is an opaque value. Only a live row owns
bytes, while metadata history survives success or explicit discard.

Commands are evaluated on the exact preimage. Dispatch validates the receipt,
retry due time and deadline before projecting a transition onto this model.
The authorizer supplies an opaque operator action ID encoding actor, operation
ID and reason. A private arrival is an authenticated matching obligation with
a fresh Hitch Event ID. Times are monotone service seconds. Failed or unknown
transactions are reconciled against durable state before retrying a command.

A row abstracts a set of separately addressable records. History grows by
one record per state change. Collection represents the guarded decision to
remove a complete history from view, independently of physical page cleanup.
New publication IDs are never reused. A permanent lane watermark rejects
replayed inputs below the settled cursor even after history has expired.
-/

structure Scope where
  publication : PublicationId
  subscription : Nat
  deriving DecidableEq

structure Origin where
  event : Nat
  partition : Nat
  offset : Nat
  deriving DecidableEq

-- An active cycle is ready for its next reservation when due. The waiting
-- phase has an open reservation (Dispatch.Phase.active).
inductive Phase where
  | active | waiting | held | queued | resolved (atTime : Nat)
  deriving DecidableEq

-- Rejection covers a Nack or HTTP failure. Timeout or worker loss can
-- leave the external effect uncertain.
inductive Failure where
  | rejected | timeout | transportError

inductive Note where
  | reserved | failed (reason : Failure) | deadLetter (reason : Failure) | succeeded
  | redriven (operator : Nat) | discarded (operator : Nat) | received

structure Record where
  cycle : Nat
  attempt : Nat
  transport : Nat
  time : Nat
  note : Note

structure Row where
  source : Origin
  payload : Option Nat
  cycle : Nat
  phase : Phase
  transport : Nat
  attempts : Nat
  revision : Nat
  history : List Record

def Row.initial (origin : Origin) (payload : Nat) : Row :=
  ⟨origin, some payload, 0, .active, origin.event, 0, 0, []⟩

inductive Action where
  | reserve | fail (reason : Failure) | succeed
  | redrive (operator : Option Nat) | discard (operator : Option Nat)
  | receive (transport : Nat) | collect

structure Command where
  cycle : Nat
  revision : Nat
  now : Nat
  action : Action

def retention : Nat := 30 * 24 * 60 * 60

-- All history records refer to the cycle on which the command acted.
def write (r : Row) (now : Nat) (note : Note) (phase : Phase) : Row :=
  { r with
    phase
    revision := r.revision + 1
    history := ⟨r.cycle, r.attempts, r.transport, now, note⟩ :: r.history }

def hold (r : Row) (now : Nat) (why : Failure) : Row :=
  write r now (.deadLetter why) .held

def resolve (r : Row) (now : Nat) (note : Note) : Row :=
  { write r now note (.resolved now) with payload := none }

-- The queued phase represents the redrive obligation committed by the same
-- Apply as the operator audit record. No direct publish to the original Topic.
def redrive (r : Row) (now operator : Nat) : Row :=
  { write r now (.redriven operator) .queued with cycle := r.cycle + 1, attempts := 0 }

def allowed (r : Row) (c : Command) : Prop :=
  match c.action with
  | .reserve => r.phase = .active ∧ r.attempts < 5
  | .fail _ | .succeed => r.phase = .waiting
  | .redrive op | .discard op => r.phase = .held ∧ op.isSome
  | .receive id => r.phase = .queued ∧ id ≠ r.source.event ∧ id ≠ r.transport
  | .collect => match r.phase with
    | .resolved t => t + retention ≤ c.now
    | _ => False

def valid (r : Row) (c : Command) : Prop :=
  c.cycle = r.cycle ∧ c.revision = r.revision ∧ allowed r c

def update (r : Row) (c : Command) : Option Row :=
  match c.action with
  | .reserve => some (write { r with attempts := r.attempts + 1 } c.now .reserved .waiting)
  | .fail reason =>
    if r.attempts = 5 then some (hold r c.now reason)
    else some (write r c.now (.failed reason) .active)
  | .succeed => some (resolve r c.now .succeeded)
  | .redrive (some op) => some (redrive r c.now op)
  | .discard (some op) => some (resolve r c.now (.discarded op))
  | .receive id => some (write { r with transport := id } c.now .received .active)
  | .collect => none
  | _ => some r

instance (r : Row) (c : Command) : Decidable (allowed r c) := by
  unfold allowed
  repeat' split
  all_goals infer_instance

instance (r : Row) (c : Command) : Decidable (valid r c) := by
  unfold valid
  infer_instance

def apply (row : Option Row) (c : Command) : Option Row :=
  match row with
  | some r => if valid r c then update r c else some r
  | none => none

theorem fifth_failure (r : Row) (now : Nat) (why : Failure)
    (live : r.phase = .waiting) (last : r.attempts = 5) :
    apply (some r) ⟨r.cycle, r.revision, now, .fail why⟩ = some (hold r now why) := by
  simp [apply, valid, allowed, live, update, last]

theorem stale_command (r : Row) (c : Command)
    (stale : c.cycle ≠ r.cycle ∨ c.revision ≠ r.revision) :
    apply (some r) c = some r := by
  rcases stale with h|h <;> simp [apply, valid, h]

theorem unauthorized (r : Row) (now : Nat) :
    apply (some r) ⟨r.cycle, r.revision, now, .redrive none⟩ = some r ∧
    apply (some r) ⟨r.cycle, r.revision, now, .discard none⟩ = some r := by
  simp [apply, valid, allowed]

-- Private retry Topics have exactly one authorized Group. The obligation
-- carries both the immutable source and the original bytes, scoped to a
-- single target. Its identity is the scope plus the new cycle number.
structure Obligation where
  scope : Scope
  cycle : Nat
  source : Origin
  payload : Nat

def obligation (k : Scope) (s : Option Row) : Option Obligation := do
  let r ← s
  guard (r.phase = .queued)
  return ⟨k, r.cycle, r.source, ← r.payload⟩

theorem handoff (k : Scope) (r : Row) (now op body : Nat)
    (dead : r.phase = .held) (data : r.payload = some body) :
    let moved := apply (some r) ⟨r.cycle, r.revision, now, .redrive (some op)⟩
    moved = some (redrive r now op) ∧
    obligation k moved = some ⟨k, r.cycle + 1, r.source, body⟩ ∧
    (redrive r now op).history =
      ⟨r.cycle, r.attempts, r.transport, now, .redriven op⟩ :: r.history := by
  simp [apply, valid, allowed, dead, update, redrive, write, obligation, data, guard]

theorem retry_arrival (r : Row) (now op later id : Nat)
    (newEvent : id ≠ r.source.event) (newTransport : id ≠ r.transport) :
    let q := redrive r now op
    let ready := write { q with transport := id } later .received .active
    apply (some q) ⟨q.cycle, q.revision, later, .receive id⟩ = some ready ∧
    ready.cycle = r.cycle + 1 ∧ ready.attempts = 0 ∧ ready.source = r.source ∧
    ready.payload = r.payload ∧ ready.transport = id := by
  simp [apply, valid, allowed, redrive, write, newEvent, newTransport, update]

theorem audited_discard (r : Row) (now op : Nat) (dead : r.phase = .held) :
    let done := resolve r now (.discarded op)
    apply (some r) ⟨r.cycle, r.revision, now, .discard (some op)⟩ = some done ∧
    done.phase = .resolved now ∧ done.payload = none ∧
    done.history = ⟨r.cycle, r.attempts, r.transport, now, .discarded op⟩ :: r.history := by
  simp [apply, valid, allowed, dead, update, resolve, write]

theorem expiry_boundary (r : Row) (finished now : Nat) (done : r.phase = .resolved finished) :
    apply (some r) ⟨r.cycle, r.revision, now, .collect⟩ =
      if finished + retention ≤ now then none else some r := by
  simp [apply, valid, allowed, done, update]

def Live (r : Row) : Prop := ∀ t, r.phase ≠ .resolved t

theorem gc_only_resolved (r : Row) (c : Command) (gone : apply (some r) c = none) :
    c.action = .collect ∧ c.cycle = r.cycle ∧ c.revision = r.revision ∧
    ∃ t, r.phase = .resolved t ∧ t + retention ≤ c.now := by
  simp only [apply] at gone
  split at gone
  next h =>
    obtain ⟨hc, hr, ha⟩ := h
    cases a : c.action <;> simp [update, a] at gone
    case fail => split at gone <;> contradiction
    case redrive op | discard op => cases op <;> contradiction
    case collect =>
      cases e : r.phase <;> simp [allowed, a, e] at ha
      exact ⟨rfl, hc, hr, _, rfl, ha⟩
  next => contradiction

-- Record lists are newest first. A later snapshot must retain every
-- earlier record unchanged. The collector deletes only complete histories.
structure Extends (r s : Row) : Prop where
  source : s.source = r.source
  cycle : r.cycle ≤ s.cycle
  history : ∃ newRecords, s.history = newRecords ++ r.history
  payload : Live s → s.payload = r.payload
  stable : ¬ Live r → s = r

theorem Extends.refl (r : Row) : Extends r r :=
  ⟨rfl, Nat.le_refl _, ⟨[], rfl⟩, fun _ => rfl, fun _ => rfl⟩

theorem Extends.trans {r s t : Row} (rs : Extends r s) (st : Extends s t) : Extends r t := by
  obtain ⟨older, ho⟩ := rs.history
  obtain ⟨newer, hn⟩ := st.history
  refine ⟨st.source.trans rs.source, Nat.le_trans rs.cycle st.cycle,
    ⟨newer ++ older, by rw [hn, ho, List.append_assoc]⟩, ?_, ?_⟩
  · intro live
    have middle : Live s := by
      apply Classical.byContradiction; intro closed
      exact closed (st.stable closed ▸ live)
    exact (st.payload live).trans (rs.payload middle)
  · intro closed
    rw [rs.stable closed] at st
    exact st.stable closed

theorem extends_step (r s : Row) (c : Command)
    (stays : apply (some r) c = some s) : Extends r s := by
  by_cases ok : valid r c
  · have ha := ok.2.2
    simp only [apply, ok, update] at stays
    repeat' split at stays
    all_goals try contradiction
    all_goals obtain rfl := Option.some.inj stays
    all_goals first
      | exact Extends.refl _
      | refine ⟨rfl, by simp [write, hold, redrive, resolve], ⟨[_], rfl⟩, ?_, ?_⟩
    all_goals simp_all [allowed, Live, hold, redrive, resolve, write]
  · simp [apply, ok] at stays
    exact stays ▸ Extends.refl r

theorem extends_trace (rows : Option Row) (s : Row) (xs : List Command)
    (stays : xs.foldl apply rows = some s) : ∃ r, rows = some r ∧ Extends r s := by
  induction xs generalizing rows with
  | nil => exact ⟨s, stays, Extends.refl s⟩
  | cons c cs ih =>
    obtain ⟨middle, h, tail⟩ := ih (apply rows c) stays
    cases rows with
    | none => simp [apply] at h
    | some r => exact ⟨r, rfl, (extends_step _ _ _ h).trans tail⟩

-- An individual state change appends exactly one record. The preimage
-- revision cannot be reused to append an extra copy of that record.
theorem mutation_logged_once (r s : Row) (c : Command)
    (changed : apply (some r) c = some s) (different : s ≠ r) :
    s.revision = r.revision + 1 ∧ (∃ record, s.history = record :: r.history) ∧
    apply (some s) c = some s := by
  have ok : valid r c := by
    apply Classical.byContradiction
    intro bad
    simp [apply, bad] at changed
    exact different changed.symm
  suffices logged : s.revision = r.revision + 1 ∧ (∃ record, s.history = record :: r.history) by
    have h := logged.1
    have rev := ok.2.1
    exact ⟨h, logged.2, stale_command _ _ (.inr (by omega))⟩
  simp only [apply, ok, update] at changed
  repeat' split at changed
  all_goals try contradiction
  all_goals obtain rfl := Option.some.inj changed
  all_goals first | contradiction | exact ⟨rfl, _, rfl⟩

-- Even across arbitrarily many failures, redrives and collection attempts,
-- retaining the original bytes does not depend on the deduplication table.
theorem pinned_trace (r : Row) (xs : List Command) (unresolved : Live r)
    (noResolution : ∀ c ∈ xs, c.action ≠ .succeed ∧ ∀ op, c.action ≠ .discard (some op)) :
    ∃ s, xs.foldl apply (some r) = some s ∧ Live s ∧
      s.payload = r.payload ∧ s.source = r.source ∧ ∃ records, s.history = records ++ r.history := by
  suffices ∃ s, xs.foldl apply (some r) = some s ∧ Live s by
    obtain ⟨s, hs, live⟩ := this
    obtain ⟨_, h, later⟩ := extends_trace _ _ _ hs
    obtain rfl := Option.some.inj h
    exact ⟨s, hs, live, later.payload live, later.source, later.history⟩
  induction xs generalizing r with
  | nil => exact ⟨r, rfl, unresolved⟩
  | cons c cs ih =>
    have no := noResolution c (by simp)
    cases h : apply (some r) c with
    | none =>
      obtain ⟨_, _, _, t, ht, _⟩ := gc_only_resolved _ _ h
      exact False.elim (unresolved t ht)
    | some s =>
      have live : Live s := by
        simp only [apply, update] at h
        repeat' split at h
        all_goals try contradiction
        all_goals obtain rfl := Option.some.inj h
        all_goals first | exact unresolved | simp_all [Live, hold, redrive, write]
      rw [List.foldl_cons, h]
      exact ih _ live fun d hd => noResolution d (List.mem_cons_of_mem c hd)

-- After either operator decision on cycle n, even a caller supplying the
-- latest revision cannot issue another decision for n. This holds after
-- arbitrary replays, new failures, further redrives and history collection.
theorem one_decision (r : Row) (now op : Nat) (dead : r.phase = .held)
    (xs : List Command) (next : Command) (same : next.cycle = r.cycle)
    (decision : ∃ actor, next.action = .redrive actor ∨ next.action = .discard actor) :
    let moved := apply (some r) ⟨r.cycle, r.revision, now, .redrive (some op)⟩
    let closed := apply (some r) ⟨r.cycle, r.revision, now, .discard (some op)⟩
    apply (xs.foldl apply moved) next = xs.foldl apply moved ∧
    apply (xs.foldl apply closed) next = xs.foldl apply closed := by
  simp only [apply, valid, allowed, dead, Option.isSome_some, and_self, ↓reduceIte, update]
  constructor
  · cases h : xs.foldl apply (some (redrive r now op)) with
    | none => rfl
    | some s =>
      obtain ⟨_, he, later⟩ := extends_trace _ _ _ h
      obtain rfl := Option.some.inj he
      have le := later.cycle
      simp only [redrive] at le
      exact stale_command _ _ (.inl (by omega))
  · cases h : xs.foldl apply (some (resolve r now (.discarded op))) with
    | none => rfl
    | some s =>
      obtain ⟨_, he, later⟩ := extends_trace _ _ _ h
      obtain rfl := Option.some.inj he
      rw [later.stable (by simp [Live, resolve, write])]
      obtain ⟨_, ha|ha⟩ := decision <;> simp [ha, resolve, write]

theorem queued_until_received (r : Row) (xs : List Command) (waiting : r.phase = .queued)
    (noArrival : ∀ c ∈ xs, ∀ id, c.action ≠ .receive id) :
    xs.foldl apply (some r) = some r := by
  induction xs with
  | nil => rfl
  | cons c cs ih =>
    have no := noArrival c (by simp)
    have blocked : ¬ allowed r c := by
      cases a : c.action <;> simp [allowed, a, waiting]
      exact False.elim (no _ a)
    simp only [List.foldl_cons, apply, valid, blocked, and_false, ↓reduceIte]
    exact ih fun d hd => noArrival d (List.mem_cons_of_mem c hd)

theorem held_until_operator (r : Row) (xs : List Command) (dead : r.phase = .held)
    (noDecision : ∀ c ∈ xs, ∀ op, c.action ≠ .redrive (some op) ∧ c.action ≠ .discard (some op)) :
    xs.foldl apply (some r) = some r := by
  induction xs with
  | nil => rfl
  | cons c cs ih =>
    have no := noDecision c (by simp)
    have blocked : ¬ allowed r c := by
      cases a : c.action <;> simp [allowed, a, dead]
      case redrive actor => cases actor <;> simp_all
      case discard actor => cases actor <;> simp_all
    simp only [List.foldl_cons, apply, valid, blocked, and_false, ↓reduceIte]
    exact ih fun d hd => noDecision d (List.mem_cons_of_mem c hd)

theorem retained_after_resolution (r : Row) (finished : Nat) (xs : List Command)
    (done : r.phase = .resolved finished)
    (early : ∀ c ∈ xs, c.now < finished + retention) :
    xs.foldl apply (some r) = some r := by
  induction xs with
  | nil => rfl
  | cons c cs ih =>
    have unchanged : apply (some r) c = some r := by
      cases h : apply (some r) c with
      | none =>
        obtain ⟨_, _, _, t, ht, overdue⟩ := gc_only_resolved r c h
        obtain rfl := Phase.resolved.inj (ht.symm.trans done)
        exact False.elim (Nat.not_le.mpr (early c (by simp)) overdue)
      | some s => exact congrArg some ((extends_step _ _ _ h).stable (fun live => live _ done))
    rw [List.foldl_cons, unchanged]
    exact ih fun d hd => early d (List.mem_cons_of_mem c hd)

-- No command can start a sixth reservation, skip the first reservation on
-- a new cycle, or reach a held entry with fewer than five failures.
def Bounded (s : Option Row) : Prop :=
  match s with
  | none => True
  | some r =>
      r.attempts ≤ 5 ∧ (r.phase = .active → r.attempts < 5) ∧
      (r.phase = .waiting → 0 < r.attempts) ∧ (r.phase = .held → r.attempts = 5) ∧
      (r.phase = .queued → r.attempts = 0)

theorem bounded_step (s : Option Row) (c : Command) (safe : Bounded s) :
    Bounded (apply s c) := by
  cases s with
  | none => trivial
  | some r =>
    by_cases ok : valid r c
    · have ha := ok.2.2
      obtain ⟨le, active, waiting, held, queued⟩ := safe
      simp only [apply, ok, update]
      repeat' split
      all_goals simp_all [allowed, Bounded, redrive, hold, resolve, write] <;> omega
    · simpa [apply, ok] using safe

theorem bounded_trace (source : Origin) (bytes : Nat) (xs : List Command) :
    Bounded (xs.foldl apply (some (Row.initial source bytes))) := by
  suffices ∀ s, Bounded s → Bounded (xs.foldl apply s) from
    this _ (by simp [Bounded, Row.initial])
  induction xs with
  | nil => exact fun _ safe => safe
  | cons c cs ih => exact fun s safe => ih _ (bounded_step s c safe)

-- All commands are local to one publication and one subscription. This
-- permits multiple open entries even on one subscription and partition.
abbrev Table := Scope → Option Row

def runAt (db : Table) (k : Scope) (xs : List Command) : Table :=
  fun other => if other = k then xs.foldl apply (db k) else db other

theorem isolation (db : Table) (k other : Scope) (xs : List Command) (distinct : other ≠ k) :
    runAt db k xs other = db other := by simp [runAt, distinct]

theorem coexist (db : Table) (k other : Scope) (r h : Row)
    (distinct : other ≠ k) (entry : db k = some r) (prior : db other = some h)
    (dead : h.phase = .held) (live : r.phase = .waiting) (last : r.attempts = 5)
    (now : Nat) (why : Failure) :
    let after := runAt db k [⟨r.cycle, r.revision, now, .fail why⟩]
    after k = some (hold r now why) ∧ after other = some h ∧
    (hold r now why).phase = .held ∧ h.phase = .held := by
  simp [runAt, entry, prior, distinct, fifth_failure r now why live last, dead]
  rfl

end Whistle.Recovery
