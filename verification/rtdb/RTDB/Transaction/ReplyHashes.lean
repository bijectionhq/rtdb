import RTDB.Transaction.DecisionEncoding

set_option autoImplicit false
set_option warningAsError true

/-!
# The bytes hashed for a reply besides its decision

Bijection's `ReplyInputs` derives from these byte strings that no two inputs of a reply share a hash. This module writes
them from the Rust source. The Verus area `reply_inputs` proves that production hashes exactly these bytes, and the link
area `decision_encoding` equates its layouts with the definitions here.

| Lean | Rust |
| --- | --- |
| `receiptBytes`, `lead` | `RetryIdentity::receipt` in `value/src/retry_identity/receipt.rs`, called by `rtdb_typed::submit::receipt_key` |
-/

namespace RTDB.Transaction.ReplyHashes

open RTDB.Core.Values (Byte)
open RTDB.Transaction.DecisionEncoding

/-! ## The receipt key -/

/-- What a receipt key hashes: its domain, the principal's 32 bytes, a zero and the whole retry key. -/
def receiptBytes (domain principal key : List Byte) : List Byte := domain ++ (principal ++ 0 :: key)

/-- What a derived key keeps of the original: the tagged horizon of a bounded key, whose first byte has its high bit set,
and the tag of a perpetual one. -/
def lead : List Byte → List Byte
  | [] => [0]
  | t :: rest => if 128 ≤ t.val ∧ 7 ≤ rest.length then t :: rest.take 7 else [0]

/-- One receipt input is of one principal and one key. -/
theorem receipt_bytes_bind {domain p q k l : List Byte} (hp : p.length = 32) (hq : q.length = 32)
    (h : receiptBytes domain p k = receiptBytes domain q l) : p = q ∧ k = l :=
  receipt_input_binds hp hq (List.append_cancel_left h)

end RTDB.Transaction.ReplyHashes
