import Std

set_option autoImplicit false

namespace RTDB.Writer.ReadPin

def earlier (left right : Int) : Int := min left right

/-- Starting with the first occupied version, the remaining versions can only lower the floor. -/
theorem every_reader_is_held (first : Int) (rest : List Int) :
    rest.foldl earlier first ≤ first ∧ ∀ time ∈ rest, rest.foldl earlier first ≤ time := by
  induction rest generalizing first with
  | nil => simp
  | cons next rest ih =>
    rw [List.foldl_cons]
    obtain ⟨le, remaining⟩ := ih (earlier first next)
    refine ⟨Int.le_trans le (Int.min_le_left first next), ?_⟩
    intro time member
    rcases List.mem_cons.mp member with same | tail
    · subst time
      exact Int.le_trans le (Int.min_le_right first next)
    · exact remaining time tail

/-- The scan chooses an actual held time, including when clocks go backwards. -/
theorem chosen_from_readers (first : Int) (rest : List Int) :
    rest.foldl earlier first ∈ first :: rest := by
  induction rest generalizing first with
  | nil => simp
  | cons next rest ih =>
    rw [List.foldl_cons]
    have held := ih (earlier first next)
    rcases List.mem_cons.mp held with head | tail
    · rw [head]
      by_cases h : first ≤ next
      · simp [earlier, Int.min_eq_left h]
      · simp [earlier, Int.min_eq_right (by omega : next ≤ first)]
    · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ tail)

end RTDB.Writer.ReadPin
