import Std

namespace RTDB.Query.BinaryLike

/-- SQL LIKE over BINARY interprets the pattern as bytes, with no escape. -/
def isPercent (token : UInt8) : Prop := token = 37

def consumesByte (token byte : UInt8) : Prop :=
  token ≠ 37 ∧ (token = 95 ∨ token = byte)

/-- Each percent owns a possibly empty prefix of the remaining input. -/
def matchesBytes : List UInt8 → List UInt8 → Prop
  | [], input => input = []
  | token :: rest, input =>
      (isPercent token ∧ ∃ front tail : List UInt8, front ++ tail = input ∧ matchesBytes rest tail) ∨
      (∃ byte tail, byte :: tail = input ∧ consumesByte token byte ∧ matchesBytes rest tail)

theorem disjoint (token byte : UInt8) (h : isPercent token) : ¬ consumesByte token byte :=
  fun single => single.1 h

theorem empty_iff (pattern : List UInt8) :
    matchesBytes pattern [] ↔ ∀ token ∈ pattern, isPercent token := by
  induction pattern with
  | nil => simp [matchesBytes]
  | cons token rest ih =>
    rw [matchesBytes]
    constructor
    · rintro (⟨wild, front, tail, eq, matched⟩ | ⟨byte, tail, eq, _⟩)
      · cases front with
        | nil =>
          change tail = [] at eq
          subst tail
          intro t member
          rcases List.mem_cons.mp member with same | later
          · rw [same]
            exact wild
          · exact ih.mp matched t later
        | cons => simp at eq
      · contradiction
    · intro all
      exact .inl ⟨all token (by simp), [], [], rfl, ih.mpr fun t mem => all t (by simp [mem])⟩

theorem percent_iff (pattern input : List UInt8) :
    matchesBytes (37 :: pattern) input ↔ ∃ front tail : List UInt8, front ++ tail = input ∧ matchesBytes pattern tail := by
  rw [matchesBytes]
  simp [isPercent, consumesByte]

/-- On nonempty input a percent can skip or extend its prefix by one byte.
Every other token must consume just the current byte. -/
theorem cons_iff (token byte : UInt8) (pattern input : List UInt8) :
    matchesBytes (token :: pattern) (byte :: input) ↔
      (isPercent token ∧
        (matchesBytes pattern (byte :: input) ∨ matchesBytes (token :: pattern) input)) ∨
      (consumesByte token byte ∧ matchesBytes pattern input) := by
  constructor
  · intro matched
    rw [matchesBytes] at matched
    rcases matched with ⟨wild, front, tail, eq, rest⟩ | ⟨head, tail, eq, single, rest⟩
    · cases front with
      | nil =>
        change tail = byte :: input at eq
        subst tail
        exact .inl ⟨wild, .inl rest⟩
      | cons first later =>
        change first :: (later ++ tail) = byte :: input at eq
        refine .inl ⟨wild, .inr ?_⟩
        rw [matchesBytes]
        exact .inl ⟨wild, later, tail, (List.cons.inj eq).2, rest⟩
    · obtain ⟨rfl, rfl⟩ := List.cons.inj eq
      exact .inr ⟨single, rest⟩
  · intro step
    rw [matchesBytes]
    rcases step with ⟨wild, zeroBytes | more⟩ | ⟨single, rest⟩
    · exact .inl ⟨wild, [], byte :: input, rfl, zeroBytes⟩
    · rw [matchesBytes] at more
      rcases more with ⟨_, front, tail, eq, rest⟩ | ⟨head, _, _, single, _⟩
      · exact .inl ⟨wild, byte :: front, tail, congrArg (List.cons byte) eq, rest⟩
      · exact (disjoint token head wild single).elim
    · exact .inr ⟨byte, input, rfl, single, rest⟩

theorem adjacent_percents (pattern input : List UInt8) :
    matchesBytes (37 :: 37 :: pattern) input ↔ matchesBytes (37 :: pattern) input := by
  constructor
  · intro matched
    obtain ⟨front, middle, eq, more⟩ := (percent_iff _ _).mp matched
    obtain ⟨extra, tail, eq', last⟩ := (percent_iff _ _).mp more
    exact (percent_iff _ _).mpr ⟨front ++ extra, tail, by rw [List.append_assoc, eq', eq], last⟩
  · intro matched
    exact (percent_iff _ _).mpr ⟨[], input, rfl, matched⟩

theorem underscore_iff (pattern : List UInt8) (byte : UInt8) (input : List UInt8) :
    matchesBytes (95 :: pattern) (byte :: input) ↔ matchesBytes pattern input := by
  rw [cons_iff]
  have ne : (95 : UInt8) ≠ 37 := by decide
  simp [isPercent, consumesByte, ne]

theorem controls : ¬ matchesBytes [95] [] ∧ matchesBytes [95] [255] ∧ ¬ consumesByte 37 37 := by
  rw [empty_iff, underscore_iff]
  have ne : (95 : UInt8) ≠ 37 := by decide
  simp [matchesBytes, isPercent, consumesByte, ne]

/-- An offset between the cursor and the input end is exactly a split of the unread suffix. -/
theorem split_offset (input : List UInt8) (pos : Nat) (within : pos ≤ input.length)
    (accept : List UInt8 → Prop) :
    (∃ stop, pos ≤ stop ∧ stop ≤ input.length ∧ accept (input.drop stop)) ↔
      ∃ front tail : List UInt8, front ++ tail = input.drop pos ∧ accept tail := by
  constructor
  · rintro ⟨stop, lower, _, accepted⟩
    refine ⟨(input.drop pos).take (stop - pos), input.drop stop, ?_, accepted⟩
    have parts := List.take_append_drop (stop - pos) (input.drop pos)
    rw [List.drop_drop, Nat.add_sub_of_le lower] at parts
    exact parts
  · rintro ⟨front, tail, parts, accepted⟩
    have size := congrArg List.length parts
    rw [List.length_append, List.length_drop] at size
    refine ⟨pos + front.length, by omega, by omega, ?_⟩
    rw [← List.drop_drop, ← parts, List.drop_left]
    exact accepted

/-- Only one byte is available to an ordinary token, and the next cursor skips it. -/
theorem byte_offset (input : List UInt8) (pos : Nat) (accept : UInt8 → List UInt8 → Prop) :
    (∃ bound : pos < input.length, accept input[pos] (input.drop (pos + 1))) ↔
      ∃ byte tail, byte :: tail = input.drop pos ∧ accept byte tail := by
  constructor
  · rintro ⟨bound, accepted⟩
    exact ⟨_, _, (List.drop_eq_getElem_cons bound).symm, accepted⟩
  · rintro ⟨byte, tail, parts, accepted⟩
    have size := congrArg List.length parts
    rw [List.length_cons, List.length_drop] at size
    have bound : pos < input.length := by omega
    rw [List.drop_eq_getElem_cons bound] at parts
    obtain ⟨rfl, rfl⟩ := List.cons.inj parts
    exact ⟨bound, accepted⟩

#print axioms split_offset
#print axioms byte_offset
#print axioms cons_iff
#print axioms adjacent_percents
#print axioms controls

end RTDB.Query.BinaryLike
