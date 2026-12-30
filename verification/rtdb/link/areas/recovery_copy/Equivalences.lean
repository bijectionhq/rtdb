import RTDB.Link.Generated
import RTDB.Reclaim.RecoveryCopy

namespace RTDB.Link.recovery_copy

open RTDB.Reclaim

theorem link_payload_spec (bytes : Nat) :
    payload_spec bytes ↔ RecoveryCopy.payload bytes := by
  unfold payload_spec RecoveryCopy.payload
  omega

def operationOf {T : Type} : Retirement T → RecoveryCopy.Retirement T
  | .Already => .complete
  | .Create => .create
  | .Replace tag => .replace tag

theorem link_retirement_spec {T : Type} [Nonempty T] (object : Option (Nat × T)) :
    operationOf (retirement_spec object) = RecoveryCopy.retire object := by
  cases object with
  | none => rfl
  | some entry =>
    rcases entry with ⟨n, tag⟩
    cases n <;> simp [retirement_spec, operationOf, RecoveryCopy.retire]

def replyOf : RetirementReply → RecoveryCopy.Reply
  | .Retired => .confirmed
  | .Lost => .lost
  | .Ambiguous => .ambiguous

theorem link_retry_spec (prior : Bool) (reply : RetirementReply) :
    retry_spec prior reply = RecoveryCopy.retry prior (replyOf reply) := by
  cases reply <;> cases prior <;> rfl

theorem link_unknown_spec (prior latest : Bool) :
    unknown_spec prior latest ↔ RecoveryCopy.unknown prior latest := by
  cases prior <;> cases latest <;> simp [unknown_spec, RecoveryCopy.unknown]

def standingOf : Stands → RecoveryCopy.Standing
  | .Nothing => .absent
  | .Retired => .tombstone
  | .Shipped => .identical
  | .Other => .different

theorem link_stands_spec (object : Option (Bool × Bool)) :
    standingOf (stands_spec object) = RecoveryCopy.classify object := by
  cases object with
  | none => rfl
  | some entry =>
    rcases entry with ⟨empty, agrees⟩
    cases empty <;> cases agrees <;> rfl

def resultOf : Except ReadbackFailure Bool → Except RecoveryCopy.Failure Bool
  | .ok found => .ok found
  | .error .Erased => .error .erased
  | .error .Conflict => .error .conflict

theorem link_readback_spec (standing : Stands) :
    resultOf (readback_spec standing) = RecoveryCopy.readback (standingOf standing) := by
  cases standing <;> rfl

#print axioms link_payload_spec
#print axioms link_retirement_spec
#print axioms link_retry_spec
#print axioms link_unknown_spec
#print axioms link_stands_spec
#print axioms link_readback_spec
#print axioms RecoveryCopy.creates_iff_absent
#print axioms RecoveryCopy.replacement_exact
#print axioms RecoveryCopy.settles_iff_confirmed
#print axioms RecoveryCopy.retry_uncertainty
#print axioms RecoveryCopy.confirms_exact_copy
#print axioms RecoveryCopy.tombstone_precedes_equality

end RTDB.Link.recovery_copy
