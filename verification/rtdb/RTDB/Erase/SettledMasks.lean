import Std

set_option autoImplicit false

namespace RTDB.Erase.SettledMasks

/-- A bound permits leaving ordinary rows in the ledger up to and including that position. -/
def omits (bound : Option Nat) (position : Nat) : Prop :=
  ∃ last, bound = some last ∧ position ≤ last

def Reusable (held now : Option Nat) : Prop :=
  ∀ position, omits held position → omits now position

theorem some_reusable (last : Nat) (now : Option Nat) :
    Reusable (some last) now ↔ omits now last := by
  constructor
  · intro reuse
    exact reuse last ⟨last, rfl, Nat.le_refl _⟩
  · rintro ⟨limit, eq, covered⟩ position ⟨cut, same, le⟩
    cases same
    exact ⟨limit, eq, Nat.le_trans le covered⟩

def combined (prior suffix : Option Nat) : Option Nat :=
  match prior, suffix with
  | none, other => other
  | other, none => other
  | some a, some b => some (max a b)

theorem combined_omits (prior suffix : Option Nat) (position : Nat) :
    omits (combined prior suffix) position ↔ omits prior position ∨ omits suffix position := by
  cases prior <;> cases suffix <;> simp [combined, omits, Nat.max_def] <;> split <;> omega

theorem reuse_requires_both (prior suffix now : Option Nat) :
    Reusable (combined prior suffix) now ↔ Reusable prior now ∧ Reusable suffix now := by
  constructor
  · intro reuse
    exact ⟨fun p left => reuse p ((combined_omits prior suffix p).mpr (.inl left)),
           fun p right => reuse p ((combined_omits prior suffix p).mpr (.inr right))⟩
  · rintro ⟨left, right⟩ p omitted
    exact ((combined_omits prior suffix p).mp omitted).elim (left p) (right p)

theorem losing_the_marker_blocks_reuse (last : Nat) (suffix : Option Nat) :
    ¬ Reusable (combined (some last) suffix) none := by
  intro reuse
  have missing := (some_reusable last none).mp ((reuse_requires_both _ _ _).mp reuse).1
  simp [omits] at missing

end RTDB.Erase.SettledMasks
