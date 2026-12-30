import RTDB.Link.Generated
import RTDB.System.Multi.SuccessionTokens

/-! Evidence of a recorded receipt. `writer/src/pipeline/receipt_evidence.rs` `reads_log`, `reads_settled` and
`reads_owned` decide the three grounds of `ReceiptsNow`, and `log/src/seat/owed.rs` `owes_none` decides whether a seat
owes a row above the prefix. Each is its Lean guard in `System.Multi.SuccessionTokens`, whose `evidence_answer` says what
the evidence gives. The token and `Recorded` have private fields, which the emitter does not translate: Verus area
`receipt_evidence` proves that they form and open exactly under these guards. -/

namespace RTDB.Link.receipt_evidence

open RTDB.System.Multi

theorem link_reads_log (ending applied : Nat) :
    reads_log ending applied ↔ SuccessionTokens.readsLog ending applied = true := by
  simp [reads_log, SuccessionTokens.readsLog]

theorem link_reads_owned (owner serves : Bool) :
    reads_owned owner serves ↔ SuccessionTokens.readsOwned owner serves false = true := by
  cases owner <;> cases serves <;> simp [reads_owned, SuccessionTokens.readsOwned]

#print axioms link_reads_log
#print axioms link_reads_owned

end RTDB.Link.receipt_evidence
