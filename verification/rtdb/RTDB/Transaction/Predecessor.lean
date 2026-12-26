import Std

namespace RTDB.Transaction.Predecessor

/-- A row that was live at the basis and has expired by the decision. -/
def expired (expiry basis : Int) (through : Option Int) : Prop :=
  basis < expiry ∧ ∀ last, through = some last → expiry ≤ last

theorem splitting_a_window_keeps_every_expiry {basis middle last expiry : Int}
    (ordered : basis ≤ middle) (bounded : middle ≤ last) :
    expired expiry basis (some last) ↔
      expired expiry basis (some middle) ∨ expired expiry middle (some last) := by
  simp [expired]
  omega

theorem adjacent_windows_never_count_twice {basis middle expiry : Int} {last : Option Int}
    (seen : expired expiry basis (some middle)) :
    ¬ expired expiry middle last := by
  intro later
  exact (Int.not_lt_of_ge (seen.2 middle rfl)) later.1

end RTDB.Transaction.Predecessor
