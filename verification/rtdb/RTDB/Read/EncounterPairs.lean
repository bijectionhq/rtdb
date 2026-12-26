import Std

set_option autoImplicit false

/-!
# Encounter candidates

A leaf names a motion, even when two boxes on opposite sides of the seam name it.
Every group uses the same signed time axis.
The search of a left motion records that motion's index at each right motion it emits.
-/

namespace RTDB.Read.EncounterPairs

def overlap (a₀ a₁ b₀ b₁ : Int) : Prop := a₀ ≤ b₁ ∧ b₀ ≤ a₁

def fresh (left right seen leftGroup rightGroup : Nat) : Prop :=
  left < right ∧ seen ≠ left ∧ leftGroup ≠ rightGroup

theorem overlap_iff_shared_instant (a₀ a₁ b₀ b₁ : Int) (a : a₀ ≤ a₁) (b : b₀ ≤ b₁) :
    overlap a₀ a₁ b₀ b₁ ↔ ∃ t, (a₀ ≤ t ∧ t ≤ a₁) ∧ (b₀ ≤ t ∧ t ≤ b₁) := by
  unfold overlap
  constructor
  · intro overlapping
    by_cases earlier : a₀ ≤ b₀
    · exact ⟨b₀, ⟨earlier, overlapping.2⟩, le_rfl, b⟩
    · exact ⟨a₀, ⟨le_rfl, a⟩, by omega, overlapping.1⟩
  · rintro ⟨t, ⟨_, _⟩, _, _⟩
    omega

/-- Pruning a disjoint hull cannot lose a contact at either endpoint. -/
theorem hull_retains_contact (a₀ a₁ b₀ b₁ lo hi : Int)
    (encloses : lo ≤ b₀ ∧ b₁ ≤ hi) (contact : overlap a₀ a₁ b₀ b₁) :
    overlap lo hi a₀ a₁ := by
  unfold overlap at *
  omega

/-- A second seam hit sees the first visit's marker, and the reverse visit fails the ordering test. -/
theorem recorded_only_once (left right seen g h : Nat) (hit : fresh left right seen g h) :
    g ≠ h ∧ ¬ fresh left right left g h ∧ ∀ prior, ¬ fresh right left prior h g := by
  unfold fresh at *
  refine ⟨hit.2.2, ?_, ?_⟩
  · simp
  · intro prior
    omega

end RTDB.Read.EncounterPairs
