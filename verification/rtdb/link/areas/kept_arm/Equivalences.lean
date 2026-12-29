import RTDB.Link.Generated
import RTDB.System.KeptOutcome

/-! `tx-derive/src/family/request/kept_arm.rs` `kind`, the contract of `kind_of` in Verus area `kept_arm`, is Lean
`RTDB.System.KeptOutcome.kindOf`. -/

namespace RTDB.Link.kept_arm

open RTDB.System

def answeredOf : KeptOutcome.Reply → Answered
  | .applied => .Applied
  | .full => .Full
  | .refused => .Refused

def submissionKindOf : KeptOutcome.Kind → SubmissionKind
  | .append => .Append
  | .maintenance => .Maintenance
  | .publication => .Publication
  | .full => .Full
  | .refusal => .Refusal

theorem link_kind (answered : KeptOutcome.Reply) (maintains publishes : Bool) :
    kind (answeredOf answered) maintains publishes =
      submissionKindOf (KeptOutcome.kindOf answered maintains publishes) := by
  cases answered <;> cases maintains <;> cases publishes <;>
    simp [kind, answeredOf, KeptOutcome.kindOf, submissionKindOf]

theorem link_was_applied (answered : KeptOutcome.Reply) :
    was_applied (answeredOf answered) = KeptOutcome.wasApplied answered := by
  cases answered <;> simp [was_applied, answeredOf, KeptOutcome.wasApplied]

#print axioms link_kind
#print axioms link_was_applied

end RTDB.Link.kept_arm
