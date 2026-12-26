import RTDB.Link.Generated
import RTDB.Cell.ReceiptRace
import RTDB.Cell.Receipts

namespace RTDB.Link.record_replace

open RTDB.Cell

theorem link_admitted (issued now skew through : Int) :
    admitted issued now skew through ↔ ReceiptRace.checks (Out := Unit) issued now skew through = none := by
  by_cases expired : issued ≤ through
  · have passed : ¬through < issued := by omega
    simp [admitted, ReceiptRace.checks, expired, passed]
  · have fresh : through < issued := by omega
    by_cases ahead : now + skew < issued
    · have late : ¬issued ≤ now + skew := by omega
      simp [admitted, ReceiptRace.checks, expired, fresh, ahead, late]
    · have timely : issued ≤ now + skew := by omega
      simp [admitted, ReceiptRace.checks, expired, fresh, ahead, timely]

private def probeOf : Receipts.Probe → Probe
  | .tell => .Tell
  | .skip => .Skip
  | .read stamp => .Read stamp

theorem link_inspect_key (issued : Option Int) (through : Int) :
    inspect_key issued through = probeOf (Receipts.inspectKey issued through) := by
  cases issued with
  | none => simp [inspect_key, probeOf, Receipts.inspectKey]
  | some stamp =>
    by_cases expired : stamp ≤ through <;> simp [inspect_key, probeOf, Receipts.inspectKey, expired]

theorem link_legacy_evidence (separated : Option Bool) :
    legacy_evidence separated ↔ Receipts.refuseEvidence separated := by
  cases separated with
  | none => simp [legacy_evidence, Receipts.refuseEvidence]
  | some found => cases found <;> simp [legacy_evidence, Receipts.refuseEvidence]

theorem link_legacy_terminal (version : Option Nat) :
    legacy_terminal version ↔ Receipts.missingPredecessor version := by
  cases version <;> simp [legacy_terminal, Receipts.missingPredecessor]

#print axioms link_inspect_key
#print axioms link_legacy_evidence
#print axioms link_legacy_terminal
#print axioms link_admitted

end RTDB.Link.record_replace
