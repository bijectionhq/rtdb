import RTDB.Link.Generated
import RTDB.Reclaim.AnswerRetirement

namespace RTDB.Link.answer_retirement

open RTDB.Reclaim

theorem link_authorize_purge {T : Type} [Nonempty T] (same covered : Bool) (judge : T) :
    authorize_purge same covered judge = AnswerRetirement.authority same covered judge := by
  cases same <;> cases covered <;> rfl

def actionOf {T : Type} : Fate T → AnswerRetirement.Action T
  | .Retire => .retire
  | .Keep => .keep
  | .Ask pos judge => .ask pos judge
  | .Leave => .fragment

theorem link_fate_spec {T : Type} [Nonempty T] (cut : Option Nat) (floor : Nat) (purge : Option T) :
    actionOf (fate_spec cut floor purge) = AnswerRetirement.action cut floor purge := by
  cases cut with
  | none => cases purge <;> rfl
  | some pos =>
    by_cases ended : pos < floor
    · cases purge <;> simp [fate_spec, actionOf, AnswerRetirement.action, ended, Nat.not_le.mpr ended]
    · cases purge <;> simp [fate_spec, actionOf, AnswerRetirement.action, ended, Nat.le_of_not_gt ended]

theorem link_ended_at_spec (cut floor : Nat) :
    ended_at_spec cut floor = AnswerRetirement.expiry cut floor := by
  by_cases ended : cut < floor
  · simp [ended_at_spec, AnswerRetirement.expiry, ended, Nat.not_le.mpr ended]
  · simp [ended_at_spec, AnswerRetirement.expiry, ended, Nat.le_of_not_gt ended]

theorem link_redeem_spec (cut floor before after : Nat) (usable addressed : Bool) :
    redeem_spec cut floor before after usable addressed ↔
      AnswerRetirement.releasable cut floor before after usable addressed := by
  simp [redeem_spec, AnswerRetirement.releasable, and_assoc]

#print axioms link_authorize_purge
#print axioms link_fate_spec
#print axioms link_ended_at_spec
#print axioms link_redeem_spec
#print axioms AnswerRetirement.an_authorized_purge_asks_the_same_judge
#print axioms AnswerRetirement.collected_iff_expired
#print axioms AnswerRetirement.expired_has_receipt
#print axioms AnswerRetirement.redeem_with_lease
#print axioms AnswerRetirement.no_redemption_after_retirement

end RTDB.Link.answer_retirement
