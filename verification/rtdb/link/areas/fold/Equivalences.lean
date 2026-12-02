import RTDB.Core.Fold
import RTDB.Link.Generated
import RTDB.Read.Ack
import RTDB.Recovery.Cover
import RTDB.Recovery.Cursor
import RTDB.Recovery.Readiness
import RTDB.Recovery.Install
import RTDB.Recovery.Select

namespace RTDB.Link.fold

theorem link_may_acknowledge (position durable applied : Nat) (readback : Bool) :
    may_acknowledge position durable applied readback ↔
      RTDB.Read.Ack.mayAcknowledge position durable applied readback = true := by
  simp [may_acknowledge, RTDB.Read.Ack.mayAcknowledge, and_assoc]


def tagReadiness : RTDB.Recovery.Readiness.Verdict → Nat
  | .regressed => 0
  | .writable _ => 1
  | .fresh _ => 2
  | .replaying _ _ => 3
  | .atCut _ => 4

theorem link_readiness_code
    (cut head : Nat) (linearizable : Bool) (sealedMine : Option Nat) (target : Nat) (writer : Bool) :
    readiness_code cut head linearizable sealedMine target writer =
      tagReadiness (RTDB.Recovery.Readiness.readiness cut head linearizable sealedMine target writer) := by
  simp [readiness_code, RTDB.Recovery.Readiness.readiness, tagReadiness]
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

def tagDecision : RTDB.Recovery.Cursor.Decision → Nat
  | .apply => 0
  | .skip => 1
  | .gap => 2
  | .regressed => 3

theorem link_decision_code (cut atPosition : Nat) (extendsTip : Bool) (overlap : Option Bool) :
    decision_code cut atPosition extendsTip overlap =
      tagDecision (RTDB.Recovery.Cursor.decide cut atPosition extendsTip overlap) := by
  have equivalentGap : (cut : Int) + 1 < (atPosition : Int) ↔ 1 < atPosition - cut := by omega
  by_cases zero : atPosition = 0 <;> by_cases withinCut : atPosition ≤ cut <;>
    by_cases gap : 1 < atPosition - cut <;> cases extendsTip <;> cases overlap <;>
    simp [decision_code, RTDB.Recovery.Cursor.decide, tagDecision, *]
  all_goals rename_i known
  all_goals cases known <;> simp

def tagClaim : RTDB.Recovery.Cursor.ClaimDecision → Nat
  | .eligible => 0
  | .inert => 1
  | .duplicate => 2
  | .gap => 3
  | .regressed => 4

theorem link_claim_code (cut atPosition : Nat) (extendsTip : Bool) (overlap : Option Bool) :
    claim_code cut atPosition extendsTip overlap =
      tagClaim (RTDB.Recovery.Cursor.decideClaim cut atPosition extendsTip overlap) := by
  unfold claim_code RTDB.Recovery.Cursor.decideClaim
  rw [link_decision_code]
  cases RTDB.Recovery.Cursor.decide cut atPosition true overlap <;> cases extendsTip <;> rfl

theorem link_announced_in_evidence (floor head position through : Nat) :
    announced_in_evidence floor head position through ↔
      RTDB.Recovery.Install.announcedInEvidence floor head position through = true := by
  simp [announced_in_evidence, RTDB.Recovery.Install.announcedInEvidence, and_assoc]

theorem link_eligible_position (floor head position through : Nat) :
    eligible_position floor head position through ↔
      RTDB.Recovery.Select.eligible floor head ⟨position, through⟩ = true := by
  simp [eligible_position, RTDB.Recovery.Select.eligible, and_assoc]
  omega

theorem link_first_suffix_position (through head : Nat) (bounded : head < 2 ^ 64) :
    first_suffix_position through head = RTDB.Recovery.Cover.firstPosition through head := by
  by_cases suffix : through < head
  · have fits : through + 1 < 2 ^ 64 := by omega
    have cast : (↑(through + 1 : Nat) : Int) = (through : Int) + 1 := by omega
    rw [first_suffix_position, RTDB.Recovery.Cover.firstPosition, ite_eq_left suffix, ite_eq_left suffix,
      ← cast, clipUnsigned_nat 64 (through + 1) fits]
  · simp [first_suffix_position, RTDB.Recovery.Cover.firstPosition, suffix]

theorem link_advances_coordinate_order (previousTime nextTime : Int) (previousOrd nextOrd : Nat) :
    advances_coordinate_order previousTime previousOrd nextTime nextOrd ↔
      RTDB.Core.Intake.admit (fun _ => some ⟨previousTime, previousOrd⟩)
        ⟨.source, ⟨nextTime, nextOrd⟩⟩ = true := by
  change advances_coordinate_order previousTime previousOrd nextTime nextOrd ↔
    decide (previousTime < nextTime ∨ (previousTime = nextTime ∧ previousOrd < nextOrd)) = true
  simp [advances_coordinate_order]

theorem link_next_ordinal (time : Int) (ordinal : Nat) :
    next_ordinal ordinal = (RTDB.Core.Intake.resumePoint (fun _ => some ⟨time, ordinal⟩)).bind
      (fun resume => if resume.ord < 2 ^ 64 then some resume.ord else none) := by
  change next_ordinal ordinal = if ordinal + 1 < 2 ^ 64 then some (ordinal + 1) else none
  have fits (before : ordinal < 18446744073709551615) : ordinal + 1 < 2 ^ 64 := by omega
  unfold next_ordinal
  by_cases before : ordinal < 18446744073709551615
  · have cast : (↑(ordinal + 1 : Nat) : Int) = (ordinal : Int) + 1 := by omega
    rw [ite_eq_left before, ite_eq_left (fits before), ← cast, clipUnsigned_nat 64 (ordinal + 1) (fits before)]
  · have exhausted : ¬ ordinal + 1 < 2 ^ 64 := by omega
    rw [ite_eq_right before, ite_eq_right exhausted]

end RTDB.Link.fold
