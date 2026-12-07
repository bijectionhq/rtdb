import RTDB.Link.Generated
import RTDB.Core.History.Time

namespace RTDB.Link.system_time

open Classical
open RTDB.Core (tMin tMax)
open RTDB.Core.History.Time (TimeReq TimeRefusal bound stepPast finish)

private def request (kind supplied observed : Int) : TimeReq :=
  if kind = 0 then .observed observed
  else if kind = 1 then .hint supplied observed
  else .explicit supplied observed

private def result : Except TimeRefusal Int → Int × Int
  | .ok time => (0, time)
  | .error (.notAfterPredecessor predecessor) => (1, predecessor)
  | .error .leadsTooFar => (2, 0)
  | .error .exhausted => (3, 0)

private theorem finished (time : Int) :
    result (finish time) = if time < tMin ∨ tMax ≤ time then (3, 0) else (0, time) := by
  by_cases lo : tMin ≤ time <;> by_cases hi : time < tMax <;>
    simp [finish, result, lo, hi, Int.not_lt.mpr, Int.not_le.mpr]

private theorem min_as_branch (supplied cap : Int) :
    min supplied cap = if cap < supplied then cap else supplied := by
  by_cases h : cap < supplied
  · simp [h, Int.min_eq_right (Int.le_of_lt h)]
  · simp [h, Int.min_eq_left (Int.le_of_not_gt h)]

private theorem step_as_branch (last time : Int) :
    max time (last + 1) = if time ≤ last then last + 1 else time := by
  by_cases h : time ≤ last
  · simp [h, Int.max_eq_right (by omega : time ≤ last + 1)]
  · simp [h, Int.max_eq_left (by omega : last + 1 ≤ time)]

theorem link_assign (bounded : Bool) (allowance : Nat) (hasPrevious : Bool)
    (previous kind supplied observed : Int) :
    assign bounded allowance hasPrevious previous kind supplied observed =
      result (RTDB.Core.History.Time.assign (if bounded then some allowance else none)
        (if hasPrevious then some previous else none) (request kind supplied observed)) := by
  by_cases automatic : kind = 0
  · subst kind
    cases bounded <;> cases hasPrevious <;>
      simp [assign, request, RTDB.Core.History.Time.assign, stepPast, step_as_branch, finished, tMin, tMax]
    all_goals split <;> rename_i h <;> (try simp [h])
  · by_cases hint : kind = 1
    · subst kind
      cases bounded <;> cases hasPrevious <;>
        simp [assign, request, RTDB.Core.History.Time.assign, bound, stepPast, step_as_branch,
          min_as_branch, finished, tMin, tMax]
      all_goals split <;> (try simp)
    · cases bounded <;> cases hasPrevious <;>
        by_cases advances : previous < supplied <;>
        by_cases under : supplied ≤ 9223372036854775807 <;>
        by_cases within : supplied ≤ observed + (allowance : Int) <;>
        by_cases lo : (-9223372036854775808 : Int) ≤ supplied <;>
        by_cases hi : supplied < 9223372036854775807 <;>
        simp [assign, request, RTDB.Core.History.Time.assign, automatic, hint, bound,
          tMin, tMax, result, finish, advances, under, within, lo, hi, Int.not_lt.mpr, Int.not_le.mpr]

end RTDB.Link.system_time
