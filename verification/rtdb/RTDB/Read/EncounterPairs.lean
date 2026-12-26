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

/-- The two clipping instants, reversed for disjoint spans. -/
def commonSpan (a₀ a₁ b₀ b₁ : Int) : Int × Int := (max a₀ b₀, min a₁ b₁)

/-- Interpolation uses differences of exact timestamps before any conversion to binary64. -/
def relativeTime (first last t : Int) : Int × Int := (t - first, last - first)

theorem commonSpan_contains (a₀ a₁ b₀ b₁ t : Int) :
    ((commonSpan a₀ a₁ b₀ b₁).1 ≤ t ∧ t ≤ (commonSpan a₀ a₁ b₀ b₁).2) ↔
      (a₀ ≤ t ∧ t ≤ a₁) ∧ (b₀ ≤ t ∧ t ≤ b₁) := by
  simp only [commonSpan, Int.max_def, Int.min_def]
  split <;> split <;> omega

theorem commonSpan_ordered (a₀ a₁ b₀ b₁ : Int) (a : a₀ ≤ a₁) (b : b₀ ≤ b₁) :
    (commonSpan a₀ a₁ b₀ b₁).1 ≤ (commonSpan a₀ a₁ b₀ b₁).2 ↔ overlap a₀ a₁ b₀ b₁ := by
  simp only [commonSpan, overlap, Int.max_def, Int.min_def]
  split <;> split <;> omega

theorem relativeTime_unchanged_by_epoch (first last t shift : Int) :
    relativeTime (first + shift) (last + shift) (t + shift) = relativeTime first last t := by
  apply Prod.ext
  · change (t + shift) - (first + shift) = t - first
    omega
  · change (last + shift) - (first + shift) = last - first
    omega

theorem relativeTime_of_common_instant (a₀ a₁ b₀ b₁ t : Int)
    (inside : (commonSpan a₀ a₁ b₀ b₁).1 ≤ t ∧ t ≤ (commonSpan a₀ a₁ b₀ b₁).2) :
    (0 ≤ (relativeTime a₀ a₁ t).1 ∧ (relativeTime a₀ a₁ t).1 ≤ (relativeTime a₀ a₁ t).2) ∧
    (0 ≤ (relativeTime b₀ b₁ t).1 ∧ (relativeTime b₀ b₁ t).1 ≤ (relativeTime b₀ b₁ t).2) := by
  have both := (commonSpan_contains a₀ a₁ b₀ b₁ t).mp inside
  simp only [relativeTime]
  omega

def fresh (left right seen leftGroup rightGroup : Nat) : Prop :=
  left < right ∧ seen ≠ left ∧ leftGroup ≠ rightGroup

/-- Charge the bounded candidate prefix and, if possible, the first excess hit. -/
def reservation (possible maximum : Nat) : Nat := min possible (maximum + 1)

def exceeded (selected maximum : Nat) : Prop := maximum < selected

theorem reserved_slot (possible maximum slot : Nat) :
    slot < reservation possible maximum ↔ slot < possible ∧ slot ≤ maximum := by
  simp only [reservation, Nat.min_def]
  split <;> omega

/-- Every new hit after a paid prefix fits the reservation.
    A refusal consumes its last slot and occurs exactly at the first excess hit. -/
theorem next_hit (possible maximum used : Nat) (available : used < possible) (paid : used ≤ maximum) :
    used + 1 ≤ reservation possible maximum ∧
      (exceeded (used + 1) maximum ↔ used = maximum) ∧
      (exceeded (used + 1) maximum → used + 1 = reservation possible maximum) := by
  simp only [reservation, Nat.min_def, exceeded]
  split <;> omega

theorem overlap_iff_shared_instant (a₀ a₁ b₀ b₁ : Int) (a : a₀ ≤ a₁) (b : b₀ ≤ b₁) :
    overlap a₀ a₁ b₀ b₁ ↔ ∃ t, (a₀ ≤ t ∧ t ≤ a₁) ∧ (b₀ ≤ t ∧ t ≤ b₁) := by
  unfold overlap
  constructor
  · intro overlapping
    by_cases earlier : a₀ ≤ b₀
    · exact ⟨b₀, ⟨earlier, overlapping.2⟩, Int.le_refl _, b⟩
    · exact ⟨a₀, ⟨Int.le_refl _, a⟩, by omega, overlapping.1⟩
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
