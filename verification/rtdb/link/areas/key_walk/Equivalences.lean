import RTDB.Link.Generated
import RTDB.Read.KeyWalk

namespace RTDB.Link.key_walk

open RTDB.Read

theorem link_directed (reverse lt gt : Bool) :
    directed reverse lt gt ↔ KeyWalk.ahead reverse lt gt = true := by
  cases reverse <;> simp [directed, KeyWalk.ahead]

theorem link_in_span (below unbounded beforeEnd : Bool) :
    in_span below unbounded beforeEnd ↔ KeyWalk.inside below unbounded beforeEnd = true := by
  simp [in_span, KeyWalk.span_exact, KeyWalk.openRange]

theorem link_still_owed (later again same : Bool) :
    still_owed later again same ↔ KeyWalk.remaining later again same = true := by
  cases again <;> simp [still_owed, KeyWalk.remaining]

theorem link_disjoint_spec (bounded overlaps : Bool) :
    disjoint_spec bounded overlaps ↔ KeyWalk.disjoint bounded overlaps = true := by
  simp [disjoint_spec, KeyWalk.disjoint]

theorem link_open_spec (unbounded ordered : Bool) :
    open_spec unbounded ordered ↔ KeyWalk.openRange unbounded ordered = true := by
  simp [open_spec, KeyWalk.openRange]

theorem link_settled_spec (later : Bool) :
    settled_spec later ↔ KeyWalk.settled later = true := by
  simp [settled_spec, KeyWalk.settled]

theorem link_leaves_keys_spec (next ranges candidates limit : Nat) :
    leaves_keys_spec next ranges candidates limit = KeyWalk.stop next ranges candidates limit := by
  by_cases drained : ranges ≤ next
  · simp [leaves_keys_spec, KeyWalk.stop, drained, Nat.not_lt_of_ge drained]
  · have more := Nat.lt_of_not_ge drained
    by_cases over : limit < candidates
    · simp [leaves_keys_spec, KeyWalk.stop, drained, more, over, Nat.not_le_of_lt over]
    · simp [leaves_keys_spec, KeyWalk.stop, drained, more, over, Nat.le_of_not_lt over]

theorem link_window_end_spec (left marked : Bool) :
    window_end_spec left marked = KeyWalk.finish left marked := by
  cases left <;> cases marked <;> rfl

end RTDB.Link.key_walk
