namespace Whistle

structure Key where
  topic : Nat
  id : Nat
  deriving DecidableEq

structure PublicationId where
  bucket : Nat
  serial : Nat
  deriving DecidableEq

namespace Publication

/-!
One stable routing bucket in a fixed cluster history. An applied step is a
serialized, revision-guarded Hitch transaction. It checks the bucket and slot
preimages and commits all required changes together. A stale proposal must
re-read them. The observed clock is trusted, in seconds. The watermark
prevents rollback, but cannot correct a fast clock. Counters never wrap.

The digest abstracts equality of immutable Message bytes including metadata.
The list of accepted obligations is ghost state, most recent first. Only the
bucket sequence, watermark and expirable slots constitute deduplication state.
-/

def window : Nat := 7 * 24 * 60 * 60

structure Entry where
  key : Key
  publication : PublicationId
  digest : Nat
  accepted : Nat

def Entry.expires (e : Entry) := e.accepted + window

structure Book where
  bucket : Nat
  serial : Nat
  watermark : Nat
  slot : Key → Option Entry
  obligations : List Entry

def empty (bucket : Nat) : Book := ⟨bucket, 0, 0, fun _ => none, []⟩

inductive Decision where
  | accepted (id : PublicationId)
  | duplicate (id : PublicationId)
  | conflict

def tick (s : Book) (observed : Nat) : Book :=
  { s with watermark := max s.watermark observed }

def fresh (s : Book) (k : Key) (digest : Nat) : Entry :=
  ⟨k, ⟨s.bucket, s.serial + 1⟩, digest, s.watermark⟩

private def insert (s : Book) (k : Key) (digest : Nat) : Book × Decision :=
  let e := fresh s k digest
  ( { s with serial := s.serial + 1,
             slot := fun i => if i = k then some e else s.slot i,
             obligations := e :: s.obligations }, .accepted e.publication)

def publish (s : Book) (observed : Nat) (k : Key) (digest : Nat) : Book × Decision :=
  let t := tick s observed
  match t.slot k with
  | none => insert t k digest
  | some e =>
    if t.watermark < e.expires then
      (t, if e.digest = digest then .duplicate e.publication else .conflict)
    else insert t k digest

-- A sweep identifies the exact incarnation observed by the expiry scan.
def collect (s : Book) (observed : Nat) (k : Key) (expected : PublicationId) : Book :=
  let t := tick s observed
  match t.slot k with
  | none => t
  | some e =>
    if e.publication = expected ∧ e.expires ≤ t.watermark then
      { t with slot := fun i => if i = k then none else t.slot i }
    else t

theorem accept_absent (s : Book) (now : Nat) (k : Key) (digest : Nat)
    (absent : s.slot k = none) :
    let e := fresh (tick s now) k digest
    let result := publish s now k digest
    result.2 = .accepted e.publication ∧
    result.1.obligations = e :: s.obligations ∧ result.1.slot k = some e := by
  simp [publish, tick, absent, insert]

theorem retry (s : Book) (now : Nat) (k : Key) (e : Entry) (other : Nat)
    (found : s.slot k = some e) (live : max s.watermark now < e.expires)
    (different : e.digest ≠ other) :
    publish s now k e.digest = (tick s now, .duplicate e.publication) ∧
    publish s now k other = (tick s now, .conflict) := by
  simp [publish, tick, found, live, different]

theorem no_early_collection (s : Book) (now : Nat) (k : Key) (e : Entry) (id : PublicationId)
    (found : s.slot k = some e) (live : max s.watermark now < e.expires) :
    collect s now k id = tick s now := by
  simp [collect, tick, found, Nat.not_le.mpr live]

theorem stale_collection (s : Book) (now : Nat) (k : Key) (e : Entry) (id : PublicationId)
    (found : s.slot k = some e) (stale : e.publication ≠ id) :
    collect s now k id = tick s now := by
  simp [collect, tick, found, stale]

theorem collection_time_independent (s : Book) (now : Nat) (k : Key) (e : Entry)
    (digest : Nat) (found : s.slot k = some e) (ended : e.expires ≤ max s.watermark now) :
    publish (collect s now k e.publication) now k digest = publish s now k digest := by
  simp [publish, collect, tick, found, ended, Nat.not_lt.mpr ended, insert, fresh,
    Nat.max_assoc]
  funext i
  split <;> simp_all

-- Equality is outside the original window, including for an identical retry.
theorem after_expiry (s : Book) (now : Nat) (k : Key) (e : Entry) (digest : Nat)
    (found : s.slot k = some e) (ended : e.expires ≤ max s.watermark now) :
    let t := tick s now
    let result := publish s now k digest
    result.2 = .accepted ⟨s.bucket, s.serial + 1⟩ ∧
    result.1.obligations = fresh t k digest :: s.obligations ∧
    result.1.slot k = some (fresh t k digest) ∧
    (collect s now k e.publication).slot k = none := by
  simp [publish, collect, tick, found, ended, Nat.not_lt.mpr ended, insert, fresh]

-- Each newer publication gets a larger ID within the bucket and starts
-- outside every earlier acceptance window for the same producer key.
def Separated (newer older : Entry) : Prop :=
  older.publication.serial < newer.publication.serial ∧
  (newer.key = older.key → older.expires ≤ newer.accepted)

structure Valid (s : Book) : Prop where
  count : s.serial = s.obligations.length
  order : s.obligations.Pairwise Separated
  bounds : ∀ e ∈ s.obligations, e.publication.bucket = s.bucket ∧
    e.publication.serial ≤ s.serial ∧ e.accepted ≤ s.watermark
  live : ∀ e ∈ s.obligations, s.watermark < e.expires → s.slot e.key = some e
  sound : ∀ k e, s.slot k = some e → e.key = k ∧ e ∈ s.obligations

theorem empty_valid (bucket : Nat) : Valid (empty bucket) := by
  constructor <;> simp [empty]

theorem tick_valid (s : Book) (now : Nat) (v : Valid s) : Valid (tick s now) := by
  refine ⟨v.count, v.order, ?_, ?_, v.sound⟩
  · intro e mem
    obtain ⟨b, n, t⟩ := v.bounds e mem
    exact ⟨b, n, Nat.le_trans t (Nat.le_max_left _ _)⟩
  · intro e mem live
    exact v.live e mem (Nat.lt_of_le_of_lt (Nat.le_max_left _ _) live)

private theorem insert_valid (s : Book) (k : Key) (d : Nat) (v : Valid s)
    (vacant : ∀ e, s.slot k = some e → e.expires ≤ s.watermark) :
    Valid (insert s k d).1 := by
  constructor
  · simp [insert, v.count]
  · refine List.pairwise_cons.mpr ⟨?_, v.order⟩
    intro e mem
    refine ⟨Nat.lt_succ_of_le (v.bounds e mem).2.1, ?_⟩
    intro same
    change k = e.key at same
    change e.expires ≤ s.watermark
    apply Nat.le_of_not_lt
    intro overlapping
    exact Nat.not_le.mpr overlapping (vacant e (same.symm ▸ v.live e mem overlapping))
  · intro e mem
    rcases List.mem_cons.mp mem with eq | old
    · subst e; simp [insert, fresh]
    · obtain ⟨b, n, t⟩ := v.bounds e old
      exact ⟨b, Nat.le_succ_of_le n, t⟩
  · intro e mem live
    rcases List.mem_cons.mp mem with eq | old
    · subst e; simp [insert, fresh]
    · have cached := v.live e old live
      have diff : e.key ≠ k := by
        intro eq
        exact Nat.not_le.mpr live (vacant e (eq ▸ cached))
      simp [insert, diff, cached]
  · intro i e hit
    by_cases same : i = k
    · simp [insert, same] at hit
      subst e; simp [insert, fresh, same]
    · simp [insert, same] at hit
      obtain ⟨key, old⟩ := v.sound i e hit
      exact ⟨key, List.mem_cons_of_mem _ old⟩

private theorem drop_valid (s : Book) (k : Key) (e : Entry) (v : Valid s)
    (found : s.slot k = some e) (ended : e.expires ≤ s.watermark) :
    Valid { s with slot := fun i => if i = k then none else s.slot i } := by
  refine ⟨v.count, v.order, v.bounds, ?_, ?_⟩
  · intro x mem live
    have cached := v.live x mem live
    have diff : x.key ≠ k := by
      intro eq
      rw [eq, found] at cached
      have same := Option.some.inj cached
      subst x
      exact Nat.not_le.mpr live ended
    simp [diff, cached]
  · intro i x hit
    change (if i = k then none else s.slot i) = some x at hit
    split at hit
    · contradiction
    · exact v.sound i x hit

inductive Action where
  | send (observed : Nat) (key : Key) (digest : Nat)
  | sweep (observed : Nat) (key : Key) (expected : PublicationId)

def step (s : Book) : Action → Book
  | .send now k d => (publish s now k d).1
  | .sweep now k id => collect s now k id

-- No operation can lose an earlier obligation, even after its slot expires.
def Extends (s t : Book) : Prop :=
  Valid t ∧ s.watermark ≤ t.watermark ∧ t.bucket = s.bucket ∧
  ∃ added, t.obligations = added ++ s.obligations

theorem step_valid (s : Book) (a : Action) (v : Valid s) : Extends s (step s a) := by
  cases a with
  | send now k d =>
    have prior := tick_valid s now v
    have newEntry : (∀ e, (tick s now).slot k = some e →
          e.expires ≤ (tick s now).watermark) →
        Extends s (insert (tick s now) k d).1 := by
      intro vacant
      exact ⟨insert_valid _ _ _ prior vacant, Nat.le_max_left _ _, rfl,
        [fresh (tick s now) k d], rfl⟩
    simp only [step, publish]
    cases h : (tick s now).slot k with
    | none => exact newEntry (by simp [h])
    | some e =>
      simp only
      split
      · exact ⟨prior, Nat.le_max_left _ _, rfl, [], rfl⟩
      · apply newEntry
        intro x hit
        rw [h] at hit
        have same := Option.some.inj hit
        subst x
        exact Nat.le_of_not_lt (by assumption)
  | sweep now k id =>
    have prior := tick_valid s now v
    have keep : Extends s (tick s now) := ⟨prior, Nat.le_max_left _ _, rfl, [], rfl⟩
    simp only [step, collect]
    cases h : (tick s now).slot k with
    | none => exact keep
    | some e =>
      simp only
      split
      next success =>
        exact ⟨drop_valid _ k e prior h success.2, Nat.le_max_left _ _, rfl, [], rfl⟩
      next => exact keep

theorem trace_valid (s : Book) (actions : List Action) (v : Valid s) :
    Extends s (actions.foldl step s) := by
  induction actions generalizing s with
  | nil => exact ⟨v, Nat.le_refl _, rfl, [], rfl⟩
  | cons a rest ih =>
    obtain ⟨valid, mono, fixed, firstBatch, before⟩ := step_valid s a v
    obtain ⟨final, later, bucket, suffix, after⟩ := ih (step s a) valid
    refine ⟨final, Nat.le_trans mono later, bucket.trans fixed, suffix ++ firstBatch, ?_⟩
    simp only [List.foldl_cons, after, before, List.append_assoc]

theorem unique_ids (s : Book) (actions : List Action) (v : Valid s) :
    ((actions.foldl step s).obligations.map Entry.publication).Nodup := by
  have order := (trace_valid s actions v).1.order
  apply List.pairwise_map.mpr
  apply order.imp
  intro newer older sep equal
  have same : newer.publication.serial = older.publication.serial :=
    congrArg PublicationId.serial equal
  exact (Nat.ne_of_lt sep.1) same.symm

theorem never_twice_in_window (s : Book) (actions : List Action) (v : Valid s) :
    (actions.foldl step s).obligations.Pairwise
      (fun newer older => newer.key = older.key → older.accepted + 604800 ≤ newer.accepted) := by
  exact (trace_valid s actions v).1.order.imp fun separated => separated.2

theorem retained_through_retries (s : Book) (actions : List Action) (v : Valid s)
    (k : Key) (e : Entry) (found : s.slot k = some e)
    (live : (actions.foldl step s).watermark < e.expires) :
    (actions.foldl step s).slot k = some e := by
  obtain ⟨same, old⟩ := v.sound _ _ found
  obtain ⟨final, _, _, added, history⟩ := trace_valid s actions v
  rw [← same]
  exact final.live e (by rw [history]; exact List.mem_append_right _ old) live

-- Periodic producers use ordinary Publish. Model the ID as an encoding of
-- (interval seconds, slot start in Unix seconds) in a fixed naming scheme.
def periodicKey (encode : Nat × Nat → Nat) (topic interval sample : Nat) : Key :=
  ⟨topic, encode (interval, sample / interval * interval)⟩

theorem periodic_key_iff (encode : Nat × Nat → Nat) (injective : Function.Injective encode)
    (topic a b first second : Nat) (positive : 0 < a) :
    periodicKey encode topic a first = periodicKey encode topic b second ↔
      a = b ∧ first / a = second / b := by
  constructor
  · intro same
    have pair := injective (congrArg Key.id same)
    have equal : a = b := congrArg Prod.fst pair
    subst b
    exact ⟨rfl, Nat.mul_right_cancel positive (congrArg Prod.snd pair)⟩
  · rintro ⟨rfl, slot⟩
    simp [periodicKey, slot]

-- The sample selects a slot. The later admission decision uses the bucket
-- clock, so matching samples alone cannot justify a retry after expiry.
theorem periodic_duplicate (s : Book) (v : Valid s) (e : Entry) (accepted : e ∈ s.obligations)
    (encode : Nat × Nat → Nat) (topic interval first second observed : Nat)
    (original : e.key = periodicKey encode topic interval first)
    (slot : first / interval = second / interval) (live : max s.watermark observed < e.expires) :
    publish s observed (periodicKey encode topic interval second) e.digest =
      (tick s observed, .duplicate e.publication) := by
  have same : periodicKey encode topic interval second = e.key := by
    simp [original, periodicKey, slot]
  have found := v.live e accepted (Nat.lt_of_le_of_lt (Nat.le_max_left _ _) live)
  simp [same, publish, tick, found, live]

end Publication
end Whistle
