import RTDB.Core.Fold
import RTDB.Link.Generated
import RTDB.Read.Ack
import RTDB.Recovery.Readiness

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

theorem link_advances_coordinate_order (previousTime nextTime : Int) (previousOrd nextOrd : Nat) :
    advances_coordinate_order previousTime previousOrd nextTime nextOrd ↔
      RTDB.Core.Intake.admissible (fun _ => some ⟨previousTime, previousOrd⟩)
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
