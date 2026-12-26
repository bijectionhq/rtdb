import RTDB.Link.Generated
import RTDB.Writer.RecordRelease

namespace RTDB.Link.record_release

open RTDB.Writer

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

#print axioms link_placed
#print axioms link_release

end RTDB.Link.record_release
