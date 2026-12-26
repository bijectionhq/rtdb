import RTDB.Link.Generated
import RTDB.Trust.RecordedPermit

namespace RTDB.Link.recorded_permit

open RTDB.Trust

def originOf : RecordedActor → RecordedPermit.Origin
  | .Configured key valid => .configured key valid
  | .Capability valid => .chain valid
  | .Development blank nul => .named blank nul

theorem link_position_stands_spec (sourceNil incarnationNil : Bool) :
    position_stands_spec sourceNil incarnationNil ↔ RecordedPermit.coordinates sourceNil incarnationNil := by
  simp [position_stands_spec, RecordedPermit.coordinates]

theorem link_audience_stands (members valid : Nat) :
    audience_stands members valid ↔ RecordedPermit.wholeAudience members valid := by
  unfold audience_stands RecordedPermit.wholeAudience
  omega

theorem link_recordable_spec (version : Nat) (missing : Bool) (actor : RecordedActor) :
    recordable_spec version missing actor ↔ RecordedPermit.supported version missing (originOf actor) := by
  cases actor with
  | Configured key valid =>
    cases key <;> simp [recordable_spec, RecordedPermit.supported, originOf, and_assoc]
  | Capability valid =>
    simp [recordable_spec, RecordedPermit.supported, originOf, and_assoc]
  | Development blank nul =>
    cases blank <;> cases nul <;>
      simp [recordable_spec, RecordedPermit.supported, RecordedPermit.subject, originOf, and_assoc]

theorem link_subject_stands (blank nul : Bool) :
    subject_stands blank nul ↔ RecordedPermit.subject blank nul := by
  simp [subject_stands, RecordedPermit.subject]

theorem link_issuer_stands (web host userInfo query fragment : Bool) :
    issuer_stands web host userInfo query fragment ↔ RecordedPermit.issuer web host userInfo query fragment := by
  simp [issuer_stands, RecordedPermit.issuer, and_assoc]

theorem link_admits_here (valid : Bool) (home : Option Bool) :
    admits_here valid home ↔ RecordedPermit.inRealm valid home := by
  cases home with
  | none => simp [admits_here, RecordedPermit.inRealm]
  | some here => cases here <;> simp [admits_here, RecordedPermit.inRealm]

#print axioms link_position_stands_spec
#print axioms link_audience_stands
#print axioms link_recordable_spec
#print axioms link_subject_stands
#print axioms link_issuer_stands
#print axioms link_admits_here

end RTDB.Link.recorded_permit
