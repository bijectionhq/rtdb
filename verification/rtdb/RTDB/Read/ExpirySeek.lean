import Std

set_option autoImplicit false

namespace RTDB.Read.ExpirySeek

/-- No instant follows the greatest timestamp.
Otherwise the bound is the least representable instant above the given one. -/
def nextInstant (instant : Int) (found : Option Int) : Prop :=
  match found with
  | none => instant = 9223372036854775807
  | some bound => instant < bound ∧ bound ≤ 9223372036854775807 ∧ ∀ t, instant < t → bound ≤ t

/-- Seeking from the lower key through the key before the upper bound keeps both endpoint decisions. -/
theorem seek_iff (after through lower instant : Int) (upper : Option Int)
    (start : nextInstant after (some lower)) (stop : nextInstant through upper)
    (representable : instant ≤ 9223372036854775807) :
    (after < instant ∧ instant ≤ through) ↔
      (lower ≤ instant ∧ ∀ bound, upper = some bound → instant < bound) := by
  change after < lower ∧ lower ≤ 9223372036854775807 ∧ ∀ t, after < t → lower ≤ t at start
  have low := start.2.2 (after + 1) (by omega)
  cases upper with
  | none =>
      change through = 9223372036854775807 at stop
      simp
      omega
  | some bound =>
      change through < bound ∧ bound ≤ 9223372036854775807 ∧ ∀ t, through < t → bound ≤ t at stop
      have high := stop.2.2 (through + 1) (by omega)
      simp
      omega

def remaining (before examined left : Nat) : Prop := left = before - examined

/-- Every resolved key spends the same budget, irrespective of how a place splits its pages. -/
theorem pages_add (before first between second left : Nat)
    (one : remaining before first between) (two : remaining between second left) :
    remaining before (first + second) left := by
  unfold remaining at *
  omega

end RTDB.Read.ExpirySeek
