import RTDB.Link.Generated
import RTDB.Writer.HoldCapture

namespace RTDB.Link.hold_capture

open RTDB.Writer

theorem link_restore_failure_spec {E : Type} [Nonempty E] (contended : Bool) (refusal : E) :
    restore_failure_spec contended refusal = HoldCapture.restoreFailure contended refusal := by
  cases contended <;> simp [restore_failure_spec, HoldCapture.restoreFailure]

#print axioms link_restore_failure_spec
#print axioms HoldCapture.exact_children
#print axioms HoldCapture.no_second_probe
#print axioms HoldCapture.only_contention_retries
#print axioms HoldCapture.opening_needs_a_matching_successor
#print axioms HoldCapture.coverage_cannot_repair_a_changed_cut

end RTDB.Link.hold_capture
