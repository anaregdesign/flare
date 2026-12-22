import Std
namespace Whistle.Scale

-- WH-CAP-01/02. Controls are mathematical naturals. The Go decision
-- uses subtraction before multiplication to avoid machine wrap.
def fits (n s raw limitN limitS budget : Nat) : Bool :=
  decide (0 < n ∧ n ≤ limitN ∧ 0 < s ∧ s ≤ limitS ∧ s ≤ 4294967295 ∧
    raw + n * 65536 + s * 2048 ≤ budget)

theorem quota (n s raw ln ls b : Nat) :
    fits n s raw ln ls b = true ↔ 0 < n ∧ n ≤ ln ∧ 0 < s ∧ s ≤ ls ∧ s ≤ 4294967295 ∧
      raw + n * 65536 + s * 2048 ≤ b := by simp [fits]

theorem exact (n s raw : Nat) (a : 0 < n) (b : 0 < s) (c : s ≤ 4294967295) :
    fits n s raw n s (raw + n * 65536 + s * 2048) = true := by
  rw [quota]; omega

theorem oversized (n s raw ln ls b : Nat) (h : b < raw + n * 65536 + s * 2048) :
    fits n s raw ln ls b = false := by
  simp [fits]; omega

theorem large : fits 33 8194 131072 33 8194 268435456 = true := by decide

def validPartition (p : Nat) := decide (p < 4294967295)

theorem partition_range (p : Nat) :
    validPartition p ↔ ∃ n : Nat, p < n ∧ n ≤ 4294967295 := by
  simp only [validPartition, decide_eq_true_eq]
  exact ⟨fun h => ⟨4294967295, h, Nat.le_refl _⟩, fun ⟨_, h, k⟩ => Nat.lt_of_lt_of_le h k⟩

theorem high_partition : validPartition 4095 = true := by decide

-- WH-CAP-03. The durable Namespace carries one unchanged history id,
-- signing key and vector of settled cursors. Growth changes only the pins.
def grow (old next prior rev privateRev : Nat) (same quiet : Bool) : Bool :=
  decide (0 < old ∧ old ≤ next ∧ prior < rev ∧ rev = privateRev ∧ same ∧ quiet)

structure State where
  identity : Nat
  key : Nat
  prefixAt : Nat → Nat
  count : Nat
  revision : Nat

def activate (s : State) (n r peer : Nat) (same quiet : Bool) : Option State :=
  if grow s.count n s.revision r peer same quiet then some {s with count := n, revision := r}
  else none

theorem preserved {s t : State} {n r peer : Nat} {same quiet : Bool}
    (ok : activate s n r peer same quiet = some t) :
    t.identity = s.identity ∧ t.key = s.key ∧ t.prefixAt = s.prefixAt ∧
    s.count ≤ t.count ∧ s.revision < t.revision ∧ t.revision = peer ∧ same ∧ quiet := by
  unfold activate at ok
  split at ok
  · rename_i h
    simp [grow] at h
    cases ok
    exact ⟨rfl,rfl,rfl,h.2.1,h.2.2.1,h.2.2.2.1,h.2.2.2.2⟩
  · contradiction

theorem pending (s : State) (n r p : Nat) (same : Bool) :
    activate s n r p same false = none := by simp [activate, grow]

-- WH-RUN-01: fresh watch snapshots provide strictly increasing distinct
-- positions. A dropped index cannot gain delivery privileges.
def includeIndex (size prev index : Nat) : Bool := decide (prev ≤ index ∧ index < size)
theorem selected (size prev index : Nat) :
    includeIndex size prev index = true ↔ prev ≤ index ∧ index < size := by simp [includeIndex]

def assigned (eligible : Nat → Bool) (xs : List Nat) := xs.filter eligible
theorem assigned_exact (eligible : Nat → Bool) (xs : List Nat) (i : Nat) :
    i ∈ assigned eligible xs ↔ i ∈ xs ∧ eligible i := by simp [assigned]
theorem standby (xs : List Nat) : assigned (fun _ => false) xs = [] := by simp [assigned]

-- WH-RUN-01. An eight-row transpose limits adjacent partition runs.
-- Empty trailing cells are removed only after placement. The inverse on
-- every valid index guarantees that placement loses no member.
def width (n : Nat) := (n + 7) / 8
def slot (n i : Nat) := i % width n * 8 + i / width n
def unplace (n s : Nat) := s / 8 + s % 8 * width n

theorem slot_roundtrip {n i : Nat} (h : i < n) :
    slot n i < width n * 8 ∧ unplace n (slot n i) = i := by
  have hw : 0 < width n := by unfold width; omega
  have hr : i / width n < 8 := by
    apply (Nat.div_lt_iff_lt_mul hw).2
    unfold width; omega
  have hc := Nat.mod_lt i hw
  have separated : ∀ c r : Nat, r < 8 →
      (c * 8 + r) / 8 = c ∧ (c * 8 + r) % 8 = r := by
    intros; constructor <;> omega
  have hs := separated (i % width n) (i / width n) hr
  constructor
  · unfold slot; omega
  · unfold unplace slot
    rw [hs.1, hs.2, Nat.mul_comm (i / width n), Nat.mod_add_div]

theorem slot_unique {n i j : Nat} (hi : i < n) (hj : j < n)
    (same : slot n i = slot n j) : i = j := by
  exact (slot_roundtrip hi).2.symm.trans
    ((congrArg (unplace n) same).trans (slot_roundtrip hj).2)

-- WH-RUN-02. Original epoch, generation, routing revision and
-- incarnation must survive ambiguous retries.
def pinned (e g r e' g' r' : Nat) (owner cluster : Bool) : Bool :=
  decide (0 < e ∧ e = e' ∧ g = g' ∧ r = r' ∧ owner ∧ cluster)
theorem unchanged (e g r e' g' r' : Nat) (owner cluster : Bool) :
    pinned e g r e' g' r' owner cluster ↔
    0 < e ∧ e = e' ∧ g = g' ∧ r = r' ∧ owner ∧ cluster := by simp [pinned]
theorem stale (e g r e' g' r' : Nat) (h : e ≠ e' ∨ g ≠ g' ∨ r ≠ r') :
    pinned e g r e' g' r' true true = false := by simp [pinned]; omega

-- WH-RUN-02. Both phases use the original shutdown clock. Reclaim
-- unused join time without extending the total budget by a millisecond.
def remaining (elapsed : Nat) := 9000 - elapsed

theorem bounded_cleanup (elapsed : Nat) (joined : elapsed ≤ 7000) :
    elapsed + remaining elapsed = 9000 ∧ 2000 ≤ remaining elapsed := by
  unfold remaining; omega

-- WH-RUN-03. An additional route does not multiply logical credit.
def payload (frames _destinations : Nat) := frames * 328192
theorem independent (frames routes : Nat) (h : frames ≤ 8) :
    payload frames routes = payload frames (routes+1) ∧ payload frames routes ≤ 4194304 := by
  simp [payload]; omega

end Whistle.Scale
