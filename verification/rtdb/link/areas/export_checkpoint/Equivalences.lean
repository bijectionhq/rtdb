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

def certificationOf : Verdict → ExportCheckpoint.Certification
  | .Exact => .exactCut
  | .Gap => .gap
  | .WrongEpoch => .wrongEpoch

theorem link_certify_spec (position : Nat) (time : Int) (epoch : Option Nat)
    (cut : Nat) (requested : Int) (writer : Nat) :
    certificationOf (certify_spec position time epoch cut requested writer) =
      ExportCheckpoint.certification position time epoch cut requested writer := by
  cases epoch with
  | none => simp [certify_spec, ExportCheckpoint.certification, certificationOf]
  | some seen =>
    by_cases atCut : position = cut ∧ time = requested <;> by_cases tenure : seen = writer <;>
      simp [certify_spec, ExportCheckpoint.certification, certificationOf, atCut, tenure]

#print axioms link_certify_spec
#print axioms ExportCheckpoint.certified_iff
#print axioms ExportCheckpoint.incomplete_precedes_tenure

theorem link_receipt_status_spec {T E : Type} [Nonempty T] [Nonempty E]
    (lookup : Except E (Option T)) :
    receipt_status_spec lookup = ExportCheckpoint.receiptStatus lookup := by
  cases lookup with
  | error reason => rfl
  | ok record => cases record <;> rfl

#print axioms link_receipt_status_spec
#print axioms ExportCheckpoint.settled_iff_published
#print axioms ExportCheckpoint.receipt_failure_iff

end RTDB.Link.export_checkpoint
