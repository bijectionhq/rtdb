import RTDB.Link.Generated
import RTDB.Writer.Flow

namespace RTDB.Link.writer_flow

open RTDB.Writer

theorem link_records_duration (finished success : Bool) :
    records_duration finished success ↔ Flow.recordsDuration finished success := by
  simp [records_duration, Flow.recordsDuration]

#print axioms link_records_duration
#print axioms Flow.failed_cut_keeps_estimate

theorem link_margin_of (budget each : Nat) :
    margin_of budget each = Flow.margin budget each := by
  simp only [margin_of, Flow.margin]
  (repeat' split) <;> omega

theorem link_free_room_spec (budget used each : Nat) :
    free_room_spec budget used each = (Flow.free budget used each : Int) := by
  simp only [free_room_spec, link_margin_of, Flow.free]
  split <;> omega

theorem link_bootstrap_size (room : Nat) :
    bootstrap_size room = Flow.bootstrap room := by
  simp only [bootstrap_size, Flow.bootstrap]
  (repeat' split) <;> omega

theorem link_group_window_spec (room each slots : Nat) :
    group_window_spec room each slots = Flow.window room each slots := by
  by_cases empty : room = 0
  · simp [group_window_spec, Flow.window, empty, Flow.bootstrap]
  · simp only [group_window_spec, link_bootstrap_size, Flow.window, empty, ↓reduceIte]
    (repeat' split) <;> omega

theorem link_cut_threshold_spec (normal incoming : Nat) :
    cut_threshold_spec normal incoming = (Flow.threshold normal incoming : Int) := by
  unfold cut_threshold_spec Flow.threshold
  (repeat' split) <;> omega

#print axioms link_margin_of
#print axioms link_free_room_spec
#print axioms link_bootstrap_size
#print axioms link_group_window_spec
#print axioms link_cut_threshold_spec
#print axioms Flow.measured_group_preserves_margin
#print axioms Flow.no_room_no_group
#print axioms Flow.bootstrap_makes_progress
#print axioms Flow.more_arrivals_advance_the_cut

end RTDB.Link.writer_flow
