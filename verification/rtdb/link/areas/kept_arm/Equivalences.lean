import RTDB.Link.Generated
import RTDB.System.KeptOutcome

/-! `tx/src/family/request/kept_arm.rs` `kind`, the contract of `kind_of` in Verus area `kept_arm`, is Lean
`RTDB.System.KeptOutcome.kindOf`. -/

namespace RTDB.Link.kept_arm

open RTDB.System

def branchOf : KeptOutcome.Arm → Branch
  | .primary => .Primary
  | .alternative => .Alternative

def answeredOf : KeptOutcome.Reply → Answered
  | .applied arm => .Applied (branchOf arm)
  | .full arm => .Full (branchOf arm)
  | .refused => .Refused

def submissionKindOf : KeptOutcome.Kind → SubmissionKind
  | .append arm => .Append (branchOf arm)
  | .maintenance arm => .Maintenance (branchOf arm)
  | .publication arm => .Publication (branchOf arm)
  | .full arm => .Full (branchOf arm)
  | .refusal => .Refusal

theorem link_kind (answered : KeptOutcome.Reply) (maintains publishes : Bool) :
    kind (answeredOf answered) maintains publishes =
      submissionKindOf (KeptOutcome.kindOf answered maintains publishes) := by
  cases answered <;> cases maintains <;> cases publishes <;>
    simp [kind, answeredOf, KeptOutcome.kindOf, submissionKindOf]

#print axioms link_kind

end RTDB.Link.kept_arm
