import RTDB.Core.Temporal.Span

set_option autoImplicit false

namespace RTDB.Transaction.StagedPresent
open RTDB.Core

/-- ValidSelect::moved compares the two half-open point answers.
An open end is represented by tMax on addressable instants. -/
def Moved (s : Span) (r c : Int) : Prop :=
  (s.mem r ∧ ¬ s.mem c) ∨ (¬ s.mem r ∧ s.mem c)

/-- For nonempty slices the tail test is exactly the least evidence covering
all possible forward grants. A future start is witnessed at the start itself. -/
theorem tail_iff (s : Span) (r : Int) (nonempty : s.lo < s.hi) :
    r < s.hi ↔ ∃ c, r ≤ c ∧ s.mem c := by
  constructor
  · intro h
    exact ⟨max r s.lo, Int.le_max_left .., Int.le_max_right .., Int.max_lt.mpr ⟨h, nonempty⟩⟩
  · rintro ⟨_, order, hit⟩
    exact Int.lt_of_le_of_lt order hit.2

/-- A current key omitted by changed_rows must have the same visible slices as at Stage.
This is a storage premise about keys, independent of the predicate and either judgment. -/
theorem key_coverage {Row Key : Type} (key : Row → Key) (changed : Key → Prop)
    (stage current : Row → Prop)
    (stable : ∀ x, ¬ changed (key x) → (current x ↔ stage x)) :
    ∀ x, current x → stage x ∨ (current x ∧ changed (key x)) := by
  intro x hx
  by_cases edit : changed (key x)
  · exact Or.inr ⟨hx, edit⟩
  · exact Or.inl ((stable x edit).mp hx)

/-- Stage checks the entire Present tail, including starts later than the grant.
The same non-temporal matcher (scope, identity and filter) interprets all three sets.
Public, non-expiring rows need no additional visibility or expiry decision.
The caller must re-establish key coverage after a restore, mask or definition change,
or use the full seek. A backwards grant conflicts before either observation. -/
theorem present_suffix {Row : Type} (valid : Row → Span)
    (matchesRow stage current suffix : Row → Prop) {r c : Int}
    (ordered : r ≤ c)
    (empty : ∀ x, stage x → matchesRow x → r < (valid x).hi → False)
    (covered : ∀ x, current x → stage x ∨ suffix x)
    (sound : ∀ x, suffix x → current x) :
    ((∃ x, current x ∧ matchesRow x ∧ (valid x).mem c) ↔
      ∃ x, suffix x ∧ matchesRow x ∧ (valid x).mem c) ∧
    ((∃ x, current x ∧ matchesRow x ∧ Moved (valid x) r c) ↔
      ∃ x, suffix x ∧ matchesRow x ∧ Moved (valid x) r c) := by
  have restrict (p : Span → Prop) (tail : ∀ s, p s → r < s.hi) :
      (∃ x, current x ∧ matchesRow x ∧ p (valid x)) ↔
        ∃ x, suffix x ∧ matchesRow x ∧ p (valid x) := by
    constructor
    · rintro ⟨x, hx, selected, yes⟩
      rcases covered x hx with old | edit
      · exact False.elim (empty x old selected (tail _ yes))
      · exact ⟨x, edit, selected, yes⟩
    · rintro ⟨x, hx, rest⟩
      exact ⟨x, sound x hx, rest⟩
  refine ⟨restrict (fun s => s.mem c) (fun _ h => Int.lt_of_le_of_lt ordered h.2),
    restrict (fun s => Moved s r c) ?_⟩
  intro s h
  rcases h with left | right
  · exact left.1.2
  · exact Int.lt_of_le_of_lt ordered right.2.2

/-- The independent Unchanged certificate excludes prefix images over the whole tail.
An edit carries both affected before- and after-images at its position.
Keep the original lower bound when comparing witnesses, including before-images
of slices whose own write preceded that bound. -/
theorem image_suffix {Row : Type} (valid : Row → Span) (matchesRow : Row → Prop)
    (image : Nat → Row → Prop) (since through head : Nat) (r c : Int)
    (basis : since ≤ through)
    (quiet : ∀ n x, since < n → n ≤ through → image n x → matchesRow x →
      r < (valid x).hi → False) (n : Nat) (x : Row) :
    (since < n ∧ n ≤ head ∧ image n x ∧ matchesRow x ∧
      ∃ t, r ≤ t ∧ t ≤ c ∧ (valid x).mem t) ↔
    (through < n ∧ n ≤ head ∧ image n x ∧ matchesRow x ∧
      ∃ t, r ≤ t ∧ t ≤ c ∧ (valid x).mem t) := by
  constructor
  · rintro ⟨afterBasis, rest⟩
    refine ⟨Nat.lt_of_not_ge ?_, rest⟩
    intro before
    obtain ⟨_, seen, selected, t, lo, _, hit⟩ := rest
    exact quiet n x afterBasis before seen selected (Int.lt_of_le_of_lt lo hit.2)
  · exact fun h => ⟨Nat.lt_of_le_of_lt basis h.1, h.2⟩

/-- Checking only At(40) would certify a missing row that moves without any edit. -/
theorem point_only_fails :
    ¬ (Span.mk 60 80).mem 40 ∧ (Span.mk 60 80).mem 60 ∧
    Moved ⟨60, 80⟩ 40 60 ∧ ¬ (Span.mk 60 80).mem 80 := by
  simp [Moved, Span.mem]

/-- A deleted before-image can touch the interior even when neither endpoint
selects it and no current version remains. -/
theorem endpoints_miss_image :
    ¬ Moved ⟨60, 80⟩ 40 80 ∧ (Span.mk 60 80).mem 70 := by
  simp [Moved, Span.mem]

end RTDB.Transaction.StagedPresent
