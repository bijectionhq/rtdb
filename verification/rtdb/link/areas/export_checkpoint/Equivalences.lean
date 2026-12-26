import RTDB.Link.Generated
import RTDB.Writer.ExportCheckpoint

namespace RTDB.Link.export_checkpoint

open RTDB.Writer

def planOf {T : Type} : Deadlines T → ExportCheckpoint.Plan T
  | .Read objects => .read objects
  | .Empty => .empty
  | .Unreadable => .unreadable
  | .Retired => .retired

theorem link_deadlines_from_spec {T : Type} [Nonempty T] (store : Option T) (slots : Bool)
    (version floor : Nat) :
    planOf (deadlines_from_spec store slots version floor) =
      ExportCheckpoint.select store slots version floor := by
  by_cases passed : version < floor
  · simp [deadlines_from_spec, ExportCheckpoint.select, passed, Nat.not_le_of_lt passed, planOf]
  · cases store <;> cases slots <;>
      simp [deadlines_from_spec, ExportCheckpoint.select, passed, Nat.le_of_not_gt passed, planOf]

#print axioms link_deadlines_from_spec
#print axioms ExportCheckpoint.floor_dominates_storage
#print axioms ExportCheckpoint.exactly_empty
#print axioms ExportCheckpoint.at_floor_read_or_refuse

end RTDB.Link.export_checkpoint
