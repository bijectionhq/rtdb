import RTDB.Core.Resolve

namespace RTDB.Erase.Receipts

export RTDB.Core.Resolve.Receipt (erase_redacts_receipt retry_unverifiable_definite)

structure ErasureReceipt (Key : Type) where
  eraseAt : Nat
  rotatedAt : Nat
  generation : Nat
  destroyed : List Key
  settlementVersions : List Nat
  deadlineEvidence : Int
  qualified : Bool

def issue_receipt (planned : ErasureReceipt Key) (settled : Key → Bool) : Option (ErasureReceipt Key) :=
  if planned.destroyed.all settled then some planned else none

theorem receipt_exact (plan : ErasureReceipt Key) (settled : Key → Bool) (receipt : ErasureReceipt Key) :
    issue_receipt plan settled = some receipt ↔
      receipt = plan ∧ ∀ key ∈ plan.destroyed, settled key = true := by
  constructor
  · intro issued
    unfold issue_receipt at issued
    split at issued
    · rename_i allSettled
      exact ⟨(Option.some.inj issued).symm, List.all_eq_true.mp allSettled⟩
    · contradiction
  · rintro ⟨rfl, allSettled⟩
    unfold issue_receipt
    rw [ite_eq_left (List.all_eq_true.mpr allSettled)]

theorem receipt_deterministic (plan : ErasureReceipt Key) (firstState laterState : Key → Bool)
    (first later : ErasureReceipt Key)
    (firstIssue : issue_receipt plan firstState = some first)
    (laterIssue : issue_receipt plan laterState = some later) :
    first = later := by
  have firstMatches := ((receipt_exact plan firstState first).mp firstIssue).1
  have laterMatches := ((receipt_exact plan laterState later).mp laterIssue).1
  exact firstMatches.trans laterMatches.symm

structure ReceiptHistory (Key : Type) where
  erasures : Nat → Prop
  rotationGeneration : Nat → Nat → Prop
  receiptCommitted : ErasureReceipt Key → Prop

def verified (history : ReceiptHistory Key) (receipt : ErasureReceipt Key) : Prop :=
  history.erasures receipt.eraseAt ∧
    history.rotationGeneration receipt.rotatedAt receipt.generation ∧
    receipt.eraseAt ≤ receipt.rotatedAt ∧ history.receiptCommitted receipt

theorem verify_sound {history : ReceiptHistory Key} {receipt : ErasureReceipt Key}
    (verifiedReceipt : verified history receipt) :
    history.erasures receipt.eraseAt ∧ history.rotationGeneration receipt.rotatedAt receipt.generation ∧
      history.receiptCommitted receipt :=
  ⟨verifiedReceipt.1, verifiedReceipt.2.1, verifiedReceipt.2.2.2⟩

end RTDB.Erase.Receipts
