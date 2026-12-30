import RTDB.Link.Generated
import RTDB.System.KeptOutcome

/-! The Verus area `kept_arm` classifies a recorded answer and selects its applied operations and whole submission. -/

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

theorem link_sole_spec (answered : KeptOutcome.Reply) (guarded : Bool) :
    sole_spec (answeredOf answered) guarded = KeptOutcome.exposesWhole answered guarded := by
  cases answered <;> cases guarded <;>
    simp [sole_spec, was_applied, answeredOf, KeptOutcome.exposesWhole, KeptOutcome.wasApplied]

#print axioms link_kind
#print axioms link_was_applied
#print axioms link_sole_spec

end RTDB.Link.kept_arm
