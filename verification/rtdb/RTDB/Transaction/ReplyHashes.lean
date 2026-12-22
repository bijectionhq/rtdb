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
| `account`, `oidc`, `member`, `credential` | `receipt_namespace::owner::digest` in `trust/src/receipt_namespace/owner.rs` |
| `messageBytes` | `domain_hash::of` in `value/src/domain_hash.rs`, called by `submit_digest`, `publish_digest` and the frame commitment |
| `commitBytes` | `plain_commitment::of` in `history/src/frame_header/plain_commitment.rs`, called by `FrameHeader::commitment` |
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

/-! ## The receipt namespace

An actor's fields follow its tag under the actors' domain, a credential's follow the credentials' domain. -/

/-- A local account, under tag 3: its name, and its incarnation where the configuration lists it. -/
abbrev account := framed.pair (fixed 16).opt

/-- An OIDC subject, under tag 1: its issuer and its name there. -/
abbrev oidc := framed.pair framed

/-- A member key, under tag 2: its cell and the digest of the key. -/
abbrev member := framed.pair (fixed 32)

/-- A credential that names no actor: the pool or the operator that issued it, and its subject key. -/
abbrev credential := (Code.either 0 1 (by decide) framed framed).pair (fixed 32)

/-! ## A message under a domain -/

def messageBytes (domain message : List Byte) : List Byte := domain ++ message

/-! ## The frame commitment -/

/-- What the seal of a frame signs hashes: a domain, the digest of `messageBytes` of the header and the record leaf. -/
def commitBytes (domain header leaf : List Byte) : List Byte := domain ++ (header ++ leaf)

end RTDB.Transaction.ReplyHashes
