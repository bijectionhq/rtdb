import RTDB.Link.Generated
import RTDB.Query.BinaryLike

namespace RTDB.Link.binary_like

theorem link_percent_spec (token : UInt8) :
    percent_spec token ↔ RTDB.Query.BinaryLike.isPercent token := by
  rfl

theorem link_consumes_spec (token byte : UInt8) :
    consumes_spec token byte ↔ RTDB.Query.BinaryLike.consumesByte token byte := by
  rfl

theorem empty_pattern_tail (pattern : List UInt8) :
    RTDB.Query.BinaryLike.matchesBytes pattern [] ↔ ∀ token ∈ pattern, percent_spec token := by
  simp only [RTDB.Query.BinaryLike.empty_iff, link_percent_spec]

open RTDB.Query.BinaryLike in
theorem byte_step (token byte : UInt8) (pattern input : List UInt8) :
    matchesBytes (token :: pattern) (byte :: input) ↔
      (percent_spec token ∧
        (matchesBytes pattern (byte :: input) ∨ matchesBytes (token :: pattern) input)) ∨
      (consumes_spec token byte ∧ matchesBytes pattern input) := by
  rw [link_percent_spec, link_consumes_spec]
  exact cons_iff token byte pattern input

/-- The suffix recurrence of regex_step::matches_from with an input offset.
The remaining pattern represents the suffix beginning at the pattern cursor. -/
def indexed (input : List UInt8) : List UInt8 → Nat → Prop
  | [], pos => pos = input.length
  | token :: rest, pos =>
      (percent_spec token ∧ ∃ stop, pos ≤ stop ∧ stop ≤ input.length ∧ indexed input rest stop) ∨
      (∃ bound : pos < input.length, consumes_spec token input[pos] ∧ indexed input rest (pos + 1))

open RTDB.Query.BinaryLike in
theorem indexed_iff (input pattern : List UInt8) (pos : Nat) (within : pos ≤ input.length) :
    indexed input pattern pos ↔ matchesBytes pattern (input.drop pos) := by
  induction pattern generalizing pos with
  | nil =>
    rw [indexed, matchesBytes, List.drop_eq_nil_iff]
    omega
  | cons token rest ih =>
    rw [indexed, matchesBytes, link_percent_spec]
    apply or_congr
    · apply and_congr_right
      intro _
      rw [← split_offset input pos within (matchesBytes rest)]
      constructor
      · rintro ⟨stop, lo, hi, accepted⟩
        exact ⟨stop, lo, hi, (ih stop hi).mp accepted⟩
      · rintro ⟨stop, lo, hi, accepted⟩
        exact ⟨stop, lo, hi, (ih stop hi).mpr accepted⟩
    · rw [← byte_offset input pos (fun byte tail => consumesByte token byte ∧ matchesBytes rest tail)]
      constructor
      · rintro ⟨bound, single, accepted⟩
        exact ⟨bound, (link_consumes_spec _ _).mp single, (ih (pos + 1) bound).mp accepted⟩
      · rintro ⟨bound, single, accepted⟩
        exact ⟨bound, (link_consumes_spec _ _).mpr single, (ih (pos + 1) bound).mpr accepted⟩

theorem whole_pattern (pattern input : List UInt8) :
    indexed input pattern 0 ↔ RTDB.Query.BinaryLike.matchesBytes pattern input := by
  simpa using indexed_iff input pattern 0 (Nat.zero_le _)

/-- The checkpoint search can stop at the input end and inspect just the remaining tokens. -/
theorem indexed_exhausted (pattern input : List UInt8) :
    indexed input pattern input.length ↔ ∀ token ∈ pattern, percent_spec token := by
  have empty : input.drop input.length = [] := List.drop_eq_nil_iff.mpr (Nat.le_refl _)
  rw [indexed_iff input pattern input.length (Nat.le_refl _), empty]
  exact empty_pattern_tail pattern

/-- Opening a new percent subsumes every later start offered by an older checkpoint. -/
theorem percent_absorbs_later (pattern input : List UInt8) (pos later : Nat)
    (ordered : pos ≤ later) (accepted : indexed input (37 :: pattern) later) :
    indexed input (37 :: pattern) pos := by
  rw [indexed] at accepted ⊢
  rcases accepted with ⟨wild, stop, lower, upper, rest⟩ | ⟨bound, single, _⟩
  · exact .inl ⟨wild, stop, Nat.le_trans ordered lower, upper, rest⟩
  · have impossible := (link_consumes_spec 37 input[later]).mp single
    exact (impossible.1 rfl).elim

#print axioms percent_absorbs_later
#print axioms indexed_exhausted
#print axioms indexed_iff
#print axioms whole_pattern
#print axioms link_percent_spec
#print axioms link_consumes_spec
#print axioms empty_pattern_tail
#print axioms byte_step

end RTDB.Link.binary_like
