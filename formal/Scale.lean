import Std
namespace Whistle.Scale

-- WH-CAP-01. A delivered partition must fit a positive uint32 count.
def validPartition (p : Nat) := decide (p < 4294967295)

theorem partition_range (p : Nat) :
    validPartition p ↔ ∃ n : Nat, p < n ∧ n ≤ 4294967295 := by
  simp only [validPartition, decide_eq_true_eq]
  exact ⟨fun h => ⟨4294967295, h, Nat.le_refl _⟩, fun ⟨_, h, k⟩ => Nat.lt_of_lt_of_le h k⟩

theorem high_partition : validPartition 4095 = true := by decide

end Whistle.Scale
