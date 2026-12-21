namespace Whistle.History

/- A resolved Subscription history has one exclusive expiry in Unix
   milliseconds. Zero denotes an unresolved lifecycle. Reads do not
   acknowledge expiry until guarded removal is durable. -/
def collect (expiry observed : Nat) (retries : List Nat) (visible : Bool) : Bool :=
  visible && (expiry == 0 || decide (retries.foldl max observed < expiry))

theorem expiry_survives_rollback (expiry observed : Nat) (retries : List Nat)
    (resolved : 0 < expiry) (elapsed : expiry ≤ observed) :
    collect expiry observed retries true = false := by
  induction retries generalizing observed with
  | nil => simp [collect, Nat.ne_of_gt resolved, Nat.not_lt.mpr elapsed]
  | cons sample tail ih =>
    exact ih (max observed sample) (Nat.le_trans elapsed (Nat.le_max_left ..))

theorem visible_before_expiry (expiry observed : Nat) (before : observed < expiry) :
    collect expiry observed [] true = true := by simp [collect, before]

theorem collected_stays_missing (expiry observed : Nat) (retries : List Nat) :
    collect expiry observed retries false = false := by simp [collect]

-- Revision keys are immutable until collection. The scan includes one
-- lookahead before fitting the encoded page and continuation to the wire.
def page (cursor high limit : Nat) (scanned : List Nat) : Option (List Nat) :=
  let expected := (List.range (min (high - cursor) (limit + 1))).map fun i => cursor + i + 1
  if scanned = expected then some (scanned.take limit) else none

theorem consecutive_revisions (cursor high limit : Nat) (scanned rows : List Nat)
    (ok : page cursor high limit scanned = some rows) :
    scanned = (List.range (min (high - cursor) (limit+1))).map (fun i => cursor+i+1) ∧
    rows = scanned.take limit := by
  simp only [page] at ok
  split at ok
  · exact ⟨by assumption, (Option.some.inj ok).symm⟩
  · contradiction

theorem complete_page (cursor high limit : Nat) (scanned rows : List Nat)
    (ok : page cursor high limit scanned = some rows) :
    rows.length = min limit (high - cursor) ∧
    ∀ rev ∈ rows, cursor < rev ∧ rev ≤ high := by
  obtain ⟨intact, rfl⟩ := consecutive_revisions _ _ _ _ _ ok
  subst scanned
  constructor
  · simp only [List.length_take, List.length_map, List.length_range]
    omega
  · intro rev member
    obtain ⟨i, inRange, rfl⟩ := List.mem_map.mp (List.mem_of_mem_take member)
    simp only [List.mem_range] at inRange
    omega

theorem purge_cannot_end_continuation (cursor high limit : Nat)
    (pending : cursor < high) : page cursor high limit [] = none := by
  simp only [page]
  split
  · rename_i erased
    have h := congrArg List.length erased
    simp only [List.length_map, List.length_range, List.length_nil] at h
    omega
  · rfl

end Whistle.History
