import RTDB.Link.Generated
import RTDB.Cell.ReceiptRace
import RTDB.Cell.Receipts

namespace RTDB.Link.receipt_write

open RTDB.Cell

private def reason : Receipts.Failure → Undecoded
  | .damage => .Damaged
  | .otherFormat => .OtherFormat

theorem link_decode_failure (codec unsupported : Bool) :
    decode_failure codec unsupported = (Receipts.decodeFailure codec unsupported).map reason := by
  cases codec <;> cases unsupported <;> simp [decode_failure, Receipts.decodeFailure, reason]

theorem link_row_failure (codec unsupported badKey : Bool) :
    row_failure (decode_failure codec unsupported).isSome badKey ↔
      Receipts.rowFailure codec unsupported badKey := by
  cases codec <;> cases unsupported <;> cases badKey <;>
    simp [row_failure, decode_failure, Receipts.rowFailure, Receipts.decodeFailure]

theorem link_same_fork_stamp (decoded recorded : Int) :
    same_fork_stamp decoded recorded ↔ ReceiptRace.sameExpiry decoded recorded := by
  simp only [same_fork_stamp, ReceiptRace.sameExpiry_iff]

theorem link_reserved_child (held : ReceiptRace.Receipt (Option Nat)) (child : Nat) :
    reserved_child (held.outcome.bind id) child ↔ ReceiptRace.grantsFork held child := by
  cases h : held.outcome <;> simp [reserved_child, ReceiptRace.grantsFork, h]

theorem an_admitted_fork_survives_cleanup (held : ReceiptRace.Receipt (Option Nat)) (child fingerprint : Nat)
    (granted : reserved_child (held.outcome.bind id) child) :
    ReceiptRace.cleanupReceipt ReceiptRace.Guards.code fingerprint (some held) = some held :=
  ReceiptRace.granted_child_survives_cleanup ((link_reserved_child held child).mp granted) fingerprint

theorem link_unfinished_of {Out : Type} (fingerprint : Nat) (held : ReceiptRace.Receipt Out) :
    unfinished_of (decide (held.fingerprint = fingerprint)) held.outcome.isSome ↔
      ReceiptRace.unfinishedOf fingerprint (some held) = true := by
  cases outcome : held.outcome <;> simp [unfinished_of, ReceiptRace.unfinishedOf, outcome]

theorem cleanup_changes_iff_unfinished {Out : Type} (fingerprint : Nat) (held : ReceiptRace.Receipt Out) :
    ReceiptRace.cleanupReceipt ReceiptRace.Guards.code fingerprint (some held) ≠ some held ↔
      unfinished_of (decide (held.fingerprint = fingerprint)) held.outcome.isSome := by
  exact (ReceiptRace.cleanup_changes_iff_finish_applies fingerprint (some held)).trans
    (link_unfinished_of fingerprint held).symm

#print axioms link_decode_failure
#print axioms link_row_failure
#print axioms link_unfinished_of
#print axioms link_same_fork_stamp
#print axioms link_reserved_child
#print axioms an_admitted_fork_survives_cleanup

end RTDB.Link.receipt_write
