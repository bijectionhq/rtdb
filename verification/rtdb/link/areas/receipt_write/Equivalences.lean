import RTDB.Link.Generated
import RTDB.Cell.ReceiptRace

namespace RTDB.Link.receipt_write

open RTDB.Cell

theorem link_unfinished_of {Out : Type} (fingerprint : Nat) (held : ReceiptRace.Receipt Out) :
    unfinished_of (decide (held.fingerprint = fingerprint)) held.outcome.isSome ↔
      ReceiptRace.unfinishedOf fingerprint (some held) = true := by
  cases outcome : held.outcome <;> simp [unfinished_of, ReceiptRace.unfinishedOf, outcome]

theorem cleanup_changes_iff_unfinished {Out : Type} (fingerprint : Nat) (held : ReceiptRace.Receipt Out) :
    ReceiptRace.cleanupReceipt ReceiptRace.Guards.code fingerprint (some held) ≠ some held ↔
      unfinished_of (decide (held.fingerprint = fingerprint)) held.outcome.isSome := by
  exact (ReceiptRace.cleanup_changes_iff_finish_applies fingerprint (some held)).trans
    (link_unfinished_of fingerprint held).symm

#print axioms link_unfinished_of

end RTDB.Link.receipt_write
