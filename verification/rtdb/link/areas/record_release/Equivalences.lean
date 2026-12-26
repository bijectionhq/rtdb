import RTDB.Link.Generated
import RTDB.Writer.RecordRelease

namespace RTDB.Link.record_release

open RTDB.Writer

theorem link_checked_opening_spec {T E : Type} [Nonempty T] [Nonempty E]
    (candidate : T) (check : Except E Bool) :
    checked_opening_spec candidate check = RecordRelease.checkedOpening candidate check := by
  cases check with
  | error reason => rfl
  | ok agrees => cases agrees <;> rfl

theorem link_placed (position version slot stream addressed : Nat) :
    placed position version slot stream addressed ↔
      RecordRelease.placed position version slot stream addressed := by
  simp [placed, RecordRelease.placed, and_assoc]

def evidenceOf {E : Type} : Evidence E → RecordRelease.Evidence E
  | .NoDigest => .noDigest
  | .Gone => .gone
  | .Restored => .restored
  | .Other => .other
  | .Disagrees => .disagrees
  | .Unknown reason => .unknown reason

theorem link_release {E : Type} [Nonempty E] (evidence : Evidence E) :
    release evidence = RecordRelease.release (evidenceOf evidence) := by
  cases evidence <;> rfl

#print axioms link_checked_opening_spec
#print axioms RecordRelease.opening_iff
#print axioms RecordRelease.unresolved_is_not_disagreement
#print axioms link_placed
#print axioms link_release

end RTDB.Link.record_release
