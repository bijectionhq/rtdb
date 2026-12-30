import RTDB.Link.Generated
import RTDB.Transaction.DecisionEncoding
import RTDB.Transaction.ReplyHashes
import RTDB.Cell.AudienceBytes

set_option linter.unusedSimpArgs false

/-! The byte layout of a decision commitment. `submit/decision/layout.rs` states which bytes `encoding` writes, and Verus
checks that production writes them. Each `*_layout` below is that statement, and each theorem equates it with the grammar
of `RTDB.Transaction.DecisionEncoding`, whose `encoding_binds` says that one encoding is one statement. The other inputs
that are hashed for a reply follow, with the byte strings of `RTDB.Transaction.ReplyHashes`. -/

namespace RTDB.Link.decision_encoding

open RTDB.Core.Values (Byte bigEndian)
open RTDB.Transaction.DecisionEncoding

/-- A Rust byte. -/
def byte (b : Byte) : UInt8 := UInt8.ofNat b.val

def lift (bytes : List Byte) : List UInt8 := bytes.map byte

theorem lift_append (a b : List Byte) : lift (a ++ b) = lift a ++ lift b := List.map_append

theorem byte_inj {a b : Byte} (h : byte a = byte b) : a = b := by
  have same := congrArg UInt8.toNat h
  simp only [byte, UInt8.toNat_ofNat'] at same
  have := a.isLt
  have := b.isLt
  exact Fin.ext (by omega)

/-- Reading Rust bytes as Lean bytes loses nothing. -/
theorem lift_inj : ∀ {a b : List Byte}, lift a = lift b → a = b
  | [], [], _ => rfl
  | [], _ :: _, h => by simp [lift] at h
  | _ :: _, [], h => by simp [lift] at h
  | x :: xs, y :: ys, h => by
    simp only [lift, List.map_cons, List.cons.injEq] at h
    rw [byte_inj h.1, lift_inj (a := xs) (b := ys) h.2]

private theorem clip_byte (n : Nat) :
    UInt8.ofNat (clipUnsigned 8 (n : Int)) = UInt8.ofNat (n % 256) := by
  have eq : clipUnsigned 8 (n : Int) = n % 256 := by
    change ((n : Int) % 256).toNat = _
    omega
  rw [eq]

private theorem bigEndian_eq (width n : Nat) :
    lift (bigEndian width n) = (List.range width).reverse.map (fun i => UInt8.ofNat (n / 256 ^ i % 256)) := by
  induction width generalizing n with
  | zero => rfl
  | succ k ih =>
    rw [bigEndian, lift, List.map_cons, ← lift, ih]
    rw [List.range_succ, List.reverse_append, List.reverse_singleton, List.singleton_append, List.map_cons]
    congr 1
    apply List.map_congr_left
    intro i hi
    rw [List.mem_reverse, List.mem_range] at hi
    have dvd : 256 ^ i * 256 ∣ 256 ^ k := by
      have : i + 1 ≤ k := hi
      rw [← Nat.pow_succ]
      exact Nat.pow_dvd_pow 256 this
    have eq : n % 256 ^ k / 256 ^ i % 256 = n / 256 ^ i % 256 := by
      calc n % 256 ^ k / 256 ^ i % 256
          = n % 256 ^ k % (256 ^ i * 256) / 256 ^ i := (Nat.mod_mul_right_div_self (n % 256 ^ k) (256 ^ i) 256).symm
        _ = n % (256 ^ i * 256) / 256 ^ i := by rw [Nat.mod_mod_of_dvd n dvd]
        _ = n / 256 ^ i % 256 := Nat.mod_mul_right_div_self n (256 ^ i) 256
    rw [eq]

theorem link_count_layout (n : Nat) : count_layout n = lift (bigEndian 8 n) := by
  have rev8 : (List.range 8).reverse = [7, 6, 5, 4, 3, 2, 1, 0] := rfl
  rw [bigEndian_eq, rev8]
  simp only [count_layout, clip_byte, List.map_cons, List.map_nil, Nat.pow_zero, Nat.pow_one, Nat.div_one]

theorem link_framed_layout (bytes : List Byte) : framed_layout (lift bytes) = lift (framed.enc bytes) := by
  simp only [framed_layout, link_count_layout, framed, lift, List.length_map, List.map_append]

private theorem tagged_bytes (tag : Byte) (rest : List Byte) :
    tagged_layout (byte tag) (lift rest) = lift (tag :: rest) := by
  simp [tagged_layout, lift]

theorem link_tagged_layout {α β : Type} (t u : Byte) (distinct : t ≠ u) (f : Code α) (g : Code β) (v : α ⊕ β) :
    (match v with
     | .inl a => tagged_layout (byte t) (lift (f.enc a))
     | .inr b => tagged_layout (byte u) (lift (g.enc b))) = lift ((Code.either t u distinct f g).enc v) := by
  cases v <;> exact tagged_bytes _ _

private theorem joined_bytes (items : List (List Byte)) : joined_layout (items.map lift) = lift items.flatten := by
  induction items with
  | nil => rw [joined_layout]; simp [lift]
  | cons item items ih =>
    rw [joined_layout]
    simp only [List.map_cons, List.length_cons, List.drop_one, List.tail_cons, ih, List.flatten_cons, lift_append]
    simp [seqIndex]

theorem body_flatten {α : Type} (f : Code α) (items : List α) : body f items = (items.map f.enc).flatten := by
  induction items with
  | nil => rfl
  | cons item items ih => simp only [body, ih, List.map_cons, List.flatten_cons]

theorem link_joined_layout {α : Type} (f : Code α) (items : List α) :
    joined_layout ((items.map f.enc).map lift) = lift (body f items) := by
  rw [joined_bytes, body_flatten]

theorem link_owner_layout (domain : List Byte) (fields : List (List Byte)) :
    owner_layout (lift domain) ((fields.map framed.enc).map lift) =
      lift (RTDB.Transaction.ReplyHashes.ownerBytes domain fields) := by
  rw [owner_layout, link_joined_layout, RTDB.Transaction.ReplyHashes.ownerBytes, lift_append]

theorem owner_inputs_bind (domain : List Byte) (as bs : List (List Byte))
    (ha : ∀ a ∈ as, framed.ok a) (hb : ∀ b ∈ bs, framed.ok b)
    (same : owner_layout (lift domain) ((as.map framed.enc).map lift) =
      owner_layout (lift domain) ((bs.map framed.enc).map lift)) : as = bs := by
  rw [link_owner_layout, link_owner_layout] at same
  exact RTDB.Transaction.ReplyHashes.owner_bytes_bind ha hb (lift_inj same)

theorem link_many_layout {α : Type} (f : Code α) (items : List α) :
    many_layout ((items.map f.enc).map lift) = lift (f.many.enc items) := by
  simp only [many_layout, link_joined_layout, link_count_layout, Code.many, lift_append, List.length_map]

/-- An option as the grammar's sum, whose first case holds no byte. -/
def choice {α : Type} : Option α → List Byte ⊕ α
  | none => .inl []
  | some a => .inr a

theorem link_option_layout {α : Type} (f : Code α) (item : Option α) :
    option_layout (item.map (fun a => lift (f.enc a))) = lift (f.opt.enc (choice item)) := by
  cases item with
  | none => exact tagged_bytes 0 []
  | some a => exact tagged_bytes 1 (f.enc a)

theorem link_applied_layout (batch : List Byte) (adds erasures : List (List Byte)) :
    applied_layout (lift batch) ((adds.map (fixed 12).enc).map lift)
      ((erasures.map (fixed 16).enc).map lift) =
      lift (1 :: applied.enc (batch, adds, erasures)) := by
  rw [applied_layout]
  simp only [link_many_layout, ← lift_append]
  refine (tagged_bytes 1 _).trans (congrArg lift ?_)
  simp only [applied, Code.pair, List.append_assoc] <;> rfl

theorem link_refused_layout (code : Byte) : refused_layout (byte code) = lift (outcome.enc (.inr [code])) := by
  rw [refused_layout]
  exact tagged_bytes 2 [code]

theorem link_statement_layout (binding key : List Byte) (o) :
    statement_layout (lift binding) (lift key) (lift (outcome.enc o)) = lift (statement.enc (binding, key, o)) := by
  simp only [statement_layout, link_framed_layout, statement, Code.pair, lift_append, List.append_assoc]
  rfl

/-- Two decisions whose production layouts are the same bytes are one decision. -/
theorem production_binds (binding binding' key key' : List Byte) (o o')
    (ok : statement.ok (binding, key, o)) (ok' : statement.ok (binding', key', o'))
    (same : statement_layout (lift binding) (lift key) (lift (outcome.enc o)) =
      statement_layout (lift binding') (lift key') (lift (outcome.enc o'))) :
    (binding, key, o) = (binding', key', o') := by
  rw [link_statement_layout, link_statement_layout] at same
  exact encoding_binds ok ok' (lift_inj same)

/-! ## The other inputs of a reply -/

theorem link_receipt_layout (domain principal key : List Byte) :
    receipt_layout (lift domain) (lift principal) (lift key) =
      lift (RTDB.Transaction.ReplyHashes.receiptBytes domain principal key) := by
  simp [receipt_layout, RTDB.Transaction.ReplyHashes.receiptBytes, lift, byte]

theorem byte_value (b : Byte) : (byte b).toNat = b.val := by
  have small : b.val < 2 ^ 8 := b.isLt
  simp only [byte, UInt8.toNat_ofNat', Nat.mod_eq_of_lt small]

theorem link_lead (key : List Byte) : lead (lift key) = lift (RTDB.Transaction.ReplyHashes.lead key) := by
  cases key with
  | nil => simp [lead, RTDB.Transaction.ReplyHashes.lead, lift, byte]
  | cons t rest =>
    have size : (lift (t :: rest)).length = rest.length + 1 := by simp [lift]
    have first : seqIndex (lift (t :: rest)) 0 = byte t := by simp [seqIndex, lift]
    by_cases bounded : 128 ≤ t.val ∧ 7 ≤ rest.length
    · have here : (8 : Int) ≤ ((lift (t :: rest)).length : Int) := by omega
      have kept : seqTake (lift (t :: rest)) 8 = lift (t :: rest.take 7) := by
        rw [seqTake, seqSubrange, ite_eq_left ⟨by omega, by omega, here⟩]
        simp [lift, List.map_take]
      rw [RTDB.Transaction.ReplyHashes.lead, ite_eq_left bounded, ← kept]
      simp only [lead, first, UInt8.le_iff_toNat_le, byte_value, size]
      exact ite_eq_left (by change rest.length + 1 ≥ 8 ∧ 128 ≤ t.val; omega)
    · rw [RTDB.Transaction.ReplyHashes.lead, ite_eq_right bounded]
      simp only [lead, first, UInt8.le_iff_toNat_le, byte_value, size]
      exact (ite_eq_right (by change ¬(rest.length + 1 ≥ 8 ∧ 128 ≤ t.val); omega)).trans (by simp [lift, byte])

theorem link_message_layout (domain message : List Byte) :
    message_layout (lift domain) (lift message) =
      lift (RTDB.Transaction.ReplyHashes.messageBytes domain message) := by
  rw [message_layout, RTDB.Transaction.ReplyHashes.messageBytes, lift_append]

theorem link_commit_layout (domain header leaf : List Byte) :
    commit_layout (lift domain) (lift header) (lift leaf) =
      lift (RTDB.Transaction.ReplyHashes.commitBytes domain header leaf) := by
  rw [commit_layout, RTDB.Transaction.ReplyHashes.commitBytes, lift_append, lift_append]

/-! ## The audience that a birth signs -/

open RTDB.Cell.AudienceBytes in
theorem link_local_member_layout (realm subject incarnation : List Byte) :
    local_member_layout (lift realm) (lift subject) (lift incarnation) =
      lift (Identity.enc (.account (realm, subject, incarnation))) := by
  rw [local_member_layout, link_framed_layout, link_framed_layout, ← lift_append, ← lift_append]
  exact tagged_bytes 0 _

open RTDB.Cell.AudienceBytes in
theorem link_oidc_member_layout (issuer subject : List Byte) :
    oidc_member_layout (lift issuer) (lift subject) = lift (Identity.enc (.oidc (issuer, subject))) := by
  rw [oidc_member_layout, link_framed_layout, link_framed_layout, ← lift_append]
  exact tagged_bytes 1 _

open RTDB.Cell.AudienceBytes in
theorem link_key_member_layout (cell digest : List Byte) :
    key_member_layout (lift cell) (lift digest) = lift (Identity.enc (.key (cell, digest))) := by
  rw [key_member_layout, link_framed_layout, ← lift_append]
  exact tagged_bytes 2 _

open RTDB.Cell.AudienceBytes in
theorem link_ceiling_layout (member : Identity) (rights : Byte) :
    ceiling_layout (lift member.enc) (byte rights) = lift (ceiling.enc (member, [rights])) := by
  rw [ceiling_layout]
  exact (lift_append member.enc [rights]).symm

open RTDB.Cell.AudienceBytes in
theorem link_restricted_layout (members : List Identity) (ceilings : List (Identity × List Byte)) :
    restricted_layout ((members.map identity.enc).map lift) ((ceilings.map ceiling.enc).map lift) =
      lift (Audience.enc (.only (members, ceilings))) := by
  rw [restricted_layout, link_many_layout, link_many_layout, ← lift_append]
  exact tagged_bytes 2 _

open RTDB.Cell.AudienceBytes in
theorem link_salted_layout (salt hidden : List Byte) :
    salted_layout (lift salt) (lift hidden) = lift (salted salt hidden) := by
  rw [salted_layout]
  exact (lift_append salt hidden).symm

#print axioms link_applied_layout
#print axioms link_statement_layout
#print axioms production_binds
#print axioms link_receipt_layout
#print axioms link_owner_layout
#print axioms owner_inputs_bind
#print axioms link_lead
#print axioms link_message_layout
#print axioms link_commit_layout
#print axioms link_local_member_layout
#print axioms link_oidc_member_layout
#print axioms link_key_member_layout
#print axioms link_ceiling_layout
#print axioms link_salted_layout
#print axioms link_restricted_layout

end RTDB.Link.decision_encoding
