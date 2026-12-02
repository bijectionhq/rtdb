import RTDB.Core.Temporal.Ceiling

namespace RTDB.Repr.Temporal

open RTDB.Core (Span)
open RTDB.Core.Temporal (Ceiling overwrite overwrite_same_time_adjacent)

def coalesced (left right : Span) : Span :=
  ⟨left.lo, right.hi⟩

theorem batch_normal_form (ceiling : Ceiling) (left right : Span) (time : Int)
    (adjacent : left.hi = right.lo) (first : left.lo ≤ left.hi) (second : right.lo ≤ right.hi) :
    overwrite (overwrite ceiling left time) right time =
      overwrite ceiling (coalesced left right) time := by
  cases left with
  | mk lo middle =>
    cases right with
    | mk next hi =>
      change middle = next at adjacent
      subst next
      exact overwrite_same_time_adjacent ⟨first, second⟩ ceiling

end RTDB.Repr.Temporal
