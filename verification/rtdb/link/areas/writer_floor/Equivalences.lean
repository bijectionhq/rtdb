import RTDB.Link.Generated
import RTDB.Writer.FloorRaise

namespace RTDB.Link.writer_floor

open RTDB.Writer

theorem link_measurement_floor_spec (held : Nat) (recorded : Option Nat) :
    measurement_floor_spec held recorded = FloorRaise.measurementFloor held recorded := by
  cases recorded with
  | none => simp [measurement_floor_spec, FloorRaise.measurementFloor]
  | some atFloor =>
    by_cases newer : held < atFloor
    · simp [measurement_floor_spec, FloorRaise.measurementFloor, newer, Nat.max_eq_right (Nat.le_of_lt newer)]
    · simp [measurement_floor_spec, FloorRaise.measurementFloor, newer, Nat.max_eq_left (Nat.le_of_not_lt newer)]

#print axioms link_measurement_floor_spec
#print axioms FloorRaise.a_later_raise_invalidates_the_scan

theorem link_boundary_limit_spec (recorded : Nat) (sealedEnd : Option Nat) :
    boundary_limit_spec recorded sealedEnd = FloorRaise.boundaryLimit recorded sealedEnd := by
  cases sealedEnd <;> simp [boundary_limit_spec, FloorRaise.boundaryLimit]

theorem link_within_head_spec (requested head : Nat) :
    within_head_spec requested head ↔ FloorRaise.admitted requested head := by
  simp [within_head_spec, FloorRaise.admitted]

theorem link_limits_raise_spec (held requested : Nat) :
    limits_raise_spec held requested ↔ FloorRaise.binding held requested := by
  simp [limits_raise_spec, FloorRaise.binding]

def reportOf : FloorRaise.PinReport → PinReport
  | .outside => .Outside
  | .below => .Below
  | .witness => .Witness

theorem link_pin_report_spec (held requested clamp : Nat) :
    pin_report_spec held requested clamp = reportOf (FloorRaise.pinReport held requested clamp) := by
  by_cases h : held < requested
  · have below : ¬ requested ≤ held := by omega
    by_cases same : held = clamp
    · subst clamp
      simp [pin_report_spec, FloorRaise.pinReport, reportOf, h, below]
    · simp [pin_report_spec, FloorRaise.pinReport, reportOf, h, below, same]
  · have outside : requested ≤ held := by omega
    simp [pin_report_spec, FloorRaise.pinReport, reportOf, h, outside]

theorem link_roll_past_cut_spec (cut : Option (Option Nat)) (raised : Option Nat) :
    roll_past_cut_spec cut raised ↔ FloorRaise.rollover cut raised := by
  cases cut <;> simp [roll_past_cut_spec, FloorRaise.rollover]

def windowOf : FloorRaise.ReactionWindow → ReactionWindow
  | .live head floor => .Live head floor
  | .checkpoint cap => .Checkpoint cap

theorem link_reaction_window_spec (head floor : Nat) (cap : Option Nat) :
    reaction_window_spec head floor cap = windowOf (FloorRaise.reactionWindow head floor cap) := by
  cases cap <;> rfl

theorem link_raise_end_spec (requested : Nat) (clamp : Option Nat) :
    raise_end_spec requested clamp = FloorRaise.target requested clamp := by
  cases clamp with
  | none => simp [raise_end_spec, FloorRaise.target]
  | some held =>
      by_cases h : held < requested
      · simp [raise_end_spec, limits_raise_spec, FloorRaise.target, h, Nat.min_eq_right (Nat.le_of_lt h)]
      · simp [raise_end_spec, limits_raise_spec, FloorRaise.target, h, Nat.min_eq_left (Nat.le_of_not_lt h)]

theorem link_needs_record_spec (goal effective : Nat) (folded : Option Nat) :
    needs_record_spec goal effective folded ↔ FloorRaise.record goal effective folded := by
  cases folded <;> simp [needs_record_spec, below, FloorRaise.record] <;> omega

theorem link_unfinished_spec (goal effective : Nat) (root : Option Nat) :
    unfinished_spec goal effective root ↔ FloorRaise.pending goal effective root := by
  cases root <;> simp [unfinished_spec, below, FloorRaise.pending] <;> omega

theorem link_collection_owed_spec (collected goal effective : Nat) :
    collection_owed_spec collected goal effective ↔ FloorRaise.collect collected goal effective := by
  by_cases h : goal < effective <;> simp [collection_owed_spec, FloorRaise.collect, h] <;> omega

#print axioms link_boundary_limit_spec
#print axioms link_within_head_spec
#print axioms link_limits_raise_spec
#print axioms link_pin_report_spec
#print axioms link_roll_past_cut_spec
#print axioms link_reaction_window_spec
#print axioms FloorRaise.witness_is_the_clamped_cut
#print axioms FloorRaise.a_missing_cut_cannot_roll
#print axioms FloorRaise.a_restore_is_independent_of_the_live_window
#print axioms link_raise_end_spec
#print axioms link_needs_record_spec
#print axioms link_unfinished_spec
#print axioms link_collection_owed_spec

end RTDB.Link.writer_floor
