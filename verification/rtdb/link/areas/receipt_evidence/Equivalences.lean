import RTDB.Link.Generated
import RTDB.System.Multi.SuccessionTokens

/-! Evidence of a recorded receipt. `writer/src/pipeline/receipt_evidence.rs` `reads_log`, `reads_settled` and
`reads_owned` decide the three grounds of `CurrentReceipts`, and `log/src/seat/owed.rs` `owes_none` decides whether a seat
owes a row above the prefix. Each is its Lean guard in `System.Multi.SuccessionTokens`, whose `evidence_answer` says what
the evidence gives. The token and `Recorded` have private fields, which the emitter does not translate: Verus area
`receipt_evidence` proves that they form and open exactly under these guards. -/

namespace RTDB.Link.receipt_evidence

open RTDB.System.Multi

theorem link_reads_log (ending applied : Nat) :
    reads_log ending applied ↔ SuccessionTokens.readsLog ending applied = true := by
  simp [reads_log, SuccessionTokens.readsLog]

theorem link_reads_settled (through applied : Nat) :
    reads_settled through applied ↔ SuccessionTokens.readsSettled through applied = true := by
  simp [reads_settled, SuccessionTokens.readsSettled]

theorem link_reads_owned (owner serves covered : Bool) :
    reads_owned owner serves covered ↔ SuccessionTokens.readsOwned owner serves covered = true := by
  cases owner <;> cases serves <;> cases covered <;> simp [reads_owned, SuccessionTokens.readsOwned]

theorem link_owes_none (stored sending : Nat) (unsettled : Bool) (head : Nat) :
    owes_none stored sending unsettled head ↔
      SuccessionTokens.owesNone stored sending unsettled head = true := by
  cases unsettled <;> simp [owes_none, SuccessionTokens.owesNone, and_assoc]

/-- The seat's production guard gives the premise of `checked_answer` that the writer applied its rows. -/
theorem owned_settled {E : Type} {me stored sending : Nat} {unsettled : Bool}
    {s : SuccessionTokens.Seat E} (sound : SuccessionTokens.Sound me s)
    (tracks : unsettled = false → sending = 0 → s.sent ≤ stored)
    (covered : owes_none stored sending unsettled s.applied) : s.applied = s.sent :=
  SuccessionTokens.owes_settled sound tracks ((link_owes_none stored sending unsettled s.applied).1 covered)

#print axioms link_reads_log
#print axioms link_reads_settled
#print axioms link_reads_owned
#print axioms link_owes_none
#print axioms owned_settled

end RTDB.Link.receipt_evidence
