import RTDB.Link.Generated
import RTDB.Writer.Session
import RTDB.Writer.Tenure

namespace RTDB.Link.writer_session

open RTDB.Writer

theorem link_next_epoch (seen : Nat) : next_epoch seen = Session.nextEpoch seen := by
  change (if seen < 18446744073709551615 then some (clipUnsigned 64 ((seen : Int) + 1)) else none) =
    (if seen < 18446744073709551615 then some (seen + 1) else none)
  split
  · rename_i room
    have fits : seen + 1 < 2 ^ 64 := by omega
    have cast : (seen : Int) + 1 = ((seen + 1 : Nat) : Int) := by simp
    rw [cast, clipUnsigned_nat _ _ fits]
  · rfl

theorem link_handoff_ok (expect : Option Nat) (cover : Nat) :
    handoff_ok expect cover = Session.handoffOk expect cover := by
  cases expect <;> simp [handoff_ok, optionNone, Session.handoffOk]

private def claimCode : Session.ClaimAdmission → UInt8
  | .displaced => 0 | .handoffFenced => 1 | .regressed => 2 | .install => 3

theorem link_claim_outcome (epoch seen : Nat) (expect : Option Nat) (cover requestedFloor applied : Nat) :
    claim_outcome epoch seen expect cover requestedFloor applied =
      claimCode (Session.claimAdmission epoch seen expect cover requestedFloor applied) := by
  by_cases stale : epoch < seen
  · simp [claim_outcome, Session.claimAdmission, stale, claimCode]
  by_cases below : cover < requestedFloor <;> by_cases past : cover < applied <;>
    cases expect with
  | none => simp [claim_outcome, Session.claimAdmission, Session.handoffOk, optionSome, stale,
      below, past, claimCode]
  | some expected =>
    by_cases same : expected = cover <;>
      simp [claim_outcome, Session.claimAdmission, Session.handoffOk, optionSome, stale,
        below, past, same, claimCode]

theorem link_may_serve (installed : Option Nat) (epoch cover applied : Nat) :
    may_serve installed epoch cover applied = Session.mayServe installed epoch cover applied := by
  simp [may_serve, Session.mayServe]

theorem link_may_append (installed : Option Nat) (epoch basis applied : Nat) :
    may_append installed epoch basis applied = Session.mayAppend installed epoch basis applied := by
  simp [may_append, Session.mayAppend]

theorem link_install_matches (claimed installed : Nat) :
    install_matches claimed installed ↔ Session.installMatches claimed installed := by
  simp [install_matches, Session.installMatches]

theorem link_can_retake (same whole custody : Bool) (applied basis : Nat) :
    can_retake same whole custody applied basis = Session.canRetake same whole custody applied basis := by
  cases same <;> cases whole <;> cases custody <;> simp [can_retake, Session.canRetake]

theorem link_ack_if_applied (last applied : Nat) (committed : Bool) :
    ack_if_applied last applied committed ↔ Session.ackIfApplied last applied committed := by
  simp [ack_if_applied, Session.ackIfApplied, RTDB.Read.Ack.mayAcknowledge, and_assoc]

theorem link_can_refuse (uncertain whole : Bool) :
    can_refuse uncertain whole ↔ Session.canRefuse uncertain whole := by
  cases uncertain <;> cases whole <;> simp [can_refuse, Session.canRefuse]

theorem link_accepts_committed (retired released : Bool) (highest epoch : Nat) :
    accepts_committed retired released highest epoch = Tenure.acceptsCommitted retired released highest epoch := by
  cases retired <;> cases released <;> simp [accepts_committed, Tenure.acceptsCommitted]

private def outcome (retry : Session.Retry) (last : Nat) : Option (Bool × Nat) :=
  match retry with
  | .committed => some (true, last)
  | .resend pos => some (false, pos)
  | .unknown => none

theorem link_retry_target (basis last head : Nat) (matched : Option Nat) (mine : Bool)
    (bounded : last < 2 ^ 64) :
    retry_target basis last head matched mine = outcome (Session.afterUnavailable basis last head matched mine) last := by
  have clip (room : head < last) : clipUnsigned 64 ((head : Int) + 1) = head + 1 := by
    have fits : head + 1 < 2 ^ 64 := by omega
    have cast : (head : Int) + 1 = ((head + 1 : Nat) : Int) := by simp
    rw [cast, clipUnsigned_nat _ _ fits]
  cases matched with
  | none => simp [retry_target, Session.afterUnavailable, outcome]
  | some through =>
    simp only [retry_target, Session.afterUnavailable, Option.some.injEq, and_assoc]
    split
    · rfl
    · split
      · rename_i proper
        rw [clip proper.2.2.2]
        rfl
      · rfl

end RTDB.Link.writer_session
