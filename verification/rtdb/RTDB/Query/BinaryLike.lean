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
          · exact same.symm ▸ wild
          · exact ih.mp matched t later
        | cons => simp at eq
      · contradiction
    · intro all
      exact .inl ⟨all token (by simp), [], [], rfl, ih.mpr fun t mem => all t (by simp [mem])⟩

theorem percent_iff (pattern input : List UInt8) :
    matchesBytes (37 :: pattern) input ↔ ∃ front tail : List UInt8, front ++ tail = input ∧ matchesBytes pattern tail := by
  rw [matchesBytes]
  simp [isPercent, consumesByte]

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
  rw [matchesBytes]
  have ne : (95 : UInt8) ≠ 37 := by decide
  simp [isPercent, consumesByte, ne]

theorem controls : ¬ matchesBytes [95] [] ∧ matchesBytes [95] [255] ∧ ¬ consumesByte 37 37 := by
  rw [empty_iff, underscore_iff]
  have ne : (95 : UInt8) ≠ 37 := by decide
  simp [matchesBytes, isPercent, consumesByte, ne]

end RTDB.Query.BinaryLike
