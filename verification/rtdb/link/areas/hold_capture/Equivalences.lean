import RTDB.Link.Generated
import RTDB.Writer.HoldCapture

namespace RTDB.Link.hold_capture

open RTDB.Writer

theorem link_capture_children_spec {T : Type} [Nonempty T] (indexed : T) (coverage : Option Bool) :
    capture_children_spec indexed coverage = HoldCapture.children indexed coverage := by
  cases coverage with
  | none => simp [capture_children_spec, HoldCapture.children]
  | some complete => cases complete <;> simp [capture_children_spec, HoldCapture.children]

theorem link_probe_issuer_spec (foreign first : Bool) :
    probe_issuer_spec foreign first ↔ HoldCapture.probeIssuer foreign first := by
  simp [probe_issuer_spec, HoldCapture.probeIssuer, and_comm]

theorem link_restore_failure_spec {E : Type} [Nonempty E] (contended : Bool) (refusal : E) :
    restore_failure_spec contended refusal = HoldCapture.restoreFailure contended refusal := by
  cases contended <;> simp [restore_failure_spec, HoldCapture.restoreFailure]

def pairOf : CutPair → HoldCapture.CutPair
  | .Cold stored through => .cold stored through
  | .Hot observed segment => .hot observed segment
  | .Changed => .changed

theorem link_stream_settles_spec (pair : CutPair) (isScoped : Bool) (lease : Option Nat)
    (epoch : Nat) (covered : Bool) :
    stream_settles_spec pair isScoped lease epoch covered ↔
      HoldCapture.streamSettles (pairOf pair) isScoped lease epoch covered := by
  cases pair <;> cases lease <;>
    simp [stream_settles_spec, superseded, HoldCapture.streamSettles, pairOf]

#print axioms link_capture_children_spec
#print axioms link_probe_issuer_spec
#print axioms link_restore_failure_spec
#print axioms link_stream_settles_spec
#print axioms HoldCapture.exact_children
#print axioms HoldCapture.no_second_probe
#print axioms HoldCapture.only_contention_retries
#print axioms HoldCapture.opening_needs_a_matching_successor
#print axioms HoldCapture.coverage_cannot_repair_a_changed_cut

end RTDB.Link.hold_capture
