import RTDB.Transaction.DecisionEncoding

set_option autoImplicit false
set_option warningAsError true

/-!
# The bytes hashed for a reply besides its decision

A proof that no two inputs of a reply share a hash starts from these byte strings. This module writes them from the Rust
source. The Verus area `reply_inputs` proves that production hashes exactly these bytes, and the
link area `decision_encoding` equates its layouts with the definitions here.

| Lean | Rust |
| --- | --- |
| `receiptBytes`, `lead` | `RetryIdentity::receipt` in `value/src/retry_identity/receipt.rs`, called by `rtdb_typed_model::submit::receipt_key` |
| `ownerBytes` | `layout::of_owner` in `trust/src/actor/layout.rs` |
| `messageBytes` | `domain_hash::of` in `value/src/domain_hash.rs`, called by `submit_digest` and the frame commitment |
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

The kind is the first field, followed by the account or key coordinates.
Each field starts with its eight-byte length, including the kind and any empty subject. -/

def ownerBytes (domain : List Byte) (fields : List (List Byte)) : List Byte :=
  domain ++ body framed fields

private theorem fields_bind : ∀ (as bs : List (List Byte)),
    (∀ a ∈ as, framed.ok a) → (∀ b ∈ bs, framed.ok b) →
    body framed as = body framed bs → as = bs
  | [], [], _, _, _ => rfl
  | [], b :: bs, _, _, h => by
    have size := congrArg List.length h
    simp only [body, framed, List.length_nil, List.length_append, RTDB.Core.Values.big_endian_length] at size
    omega
  | a :: as, [], _, _, h => by
    have size := congrArg List.length h
    simp only [body, framed, List.length_nil, List.length_append, RTDB.Core.Values.big_endian_length] at size
    omega
  | a :: as, b :: bs, ha, hb, h => by
    obtain ⟨same, rest⟩ := framed.sep a b (body framed as) (body framed bs)
      (ha a List.mem_cons_self) (hb b List.mem_cons_self) h
    have tail := fields_bind as bs (fun c m => ha c (List.mem_cons_of_mem a m))
      (fun c m => hb c (List.mem_cons_of_mem b m)) rest
    rw [same, tail]

/-- Equality of the inputs to the receipt owner hash determines every field in order. -/
theorem owner_bytes_bind {domain : List Byte} {as bs : List (List Byte)}
    (ha : ∀ a ∈ as, framed.ok a) (hb : ∀ b ∈ bs, framed.ok b)
    (h : ownerBytes domain as = ownerBytes domain bs) : as = bs :=
  fields_bind as bs ha hb (List.append_cancel_left h)

/-! ## A message under a domain -/

def messageBytes (domain message : List Byte) : List Byte := domain ++ message

/-! ## The frame commitment -/

/-- What the seal of a frame signs hashes: a domain, the digest of `messageBytes` of the header and the record leaf. -/
def commitBytes (domain header leaf : List Byte) : List Byte := domain ++ (header ++ leaf)

end RTDB.Transaction.ReplyHashes
