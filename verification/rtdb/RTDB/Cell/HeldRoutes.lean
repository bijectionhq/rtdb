import Std

namespace RTDB.Cell.HeldRoutes

/-- Exclusive end of a shared suffix, in mathematical indices before the platform bound. -/
def pageEnd (offset entries limit : Int) : Int := min entries (offset + limit)

theorem successive_pages_compose (offset entries first second : Int) (nonnegative : 0 ≤ second) :
    pageEnd (pageEnd offset entries first) entries second = pageEnd offset entries (first + second) := by
  unfold pageEnd
  omega

/-- A page read after `start` holds entries numbered from `start + 1` through `start + listed`. -/
def coversNext (start cursor listed : Nat) : Prop :=
  start < cursor + 1 ∧ cursor + 1 ≤ start + listed

theorem next_entry_has_exactly_one_index (start cursor listed : Nat) :
    coversNext start cursor listed ↔
      ∃ offset, offset < listed ∧ start + 1 + offset = cursor + 1 ∧
        ∀ other, start + 1 + other = cursor + 1 → other = offset := by
  unfold coversNext
  constructor
  · intro inside
    refine ⟨cursor - start, by omega, by omega, ?_⟩
    intro other same
    omega
  · rintro ⟨offset, bound, same, _⟩
    omega

inductive Refusal where
  | expired (floor : Nat)
  | ahead

/-- The floor is shared across the pool. A rejected request past the tip only speaks for its own cursor. -/
def refusalApplies (start cursor : Nat) : Refusal → Prop
  | .expired floor => cursor + 1 < floor
  | .ahead => start = cursor

theorem expiration_cannot_follow_the_floor (start cursor floor : Nat) (kept : floor ≤ cursor + 1) :
    ¬ refusalApplies start cursor (.expired floor) :=
  Nat.not_lt.mpr kept

theorem ahead_is_local_to_the_asked_cursor (start first second : Nat)
    (a : refusalApplies start first .ahead) (b : refusalApplies start second .ahead) :
    first = second := by
  simp only [refusalApplies] at a b
  exact a.symm.trans b

end RTDB.Cell.HeldRoutes
