import RTDB.Link.Generated
import RTDB.Writer.Policy

namespace RTDB.Link.takeover_policy

open RTDB.Writer

private def code : Policy.Classification → UInt8
  | .gone => 0
  | .serving => 1
  | .redirectReleased => 2
  | .redirectHolder => 3
  | .wake => 4
  | .failover => 5

theorem link_classify_spec (ended mine released releasedElsewhere writer reachable : Bool)
    (releasedNotMine : released = true → mine = false) :
    classify_spec ended mine released releasedElsewhere writer reachable =
      code (Policy.classify ended mine released releasedElsewhere writer reachable) := by
  cases ended <;> cases mine <;> cases released <;> cases releasedElsewhere <;>
    cases writer <;> cases reachable <;> simp_all [classify_spec, code, Policy.classify]

end RTDB.Link.takeover_policy
