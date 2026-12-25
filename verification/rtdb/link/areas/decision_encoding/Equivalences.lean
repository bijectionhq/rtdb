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

theorem link_count_layout (n : Nat) : count_layout n = lift (bigEndian 8 n) := by
  simp only [count_layout, clip_byte, lift, bigEndian, List.map_cons, List.map_nil, byte]
  repeat' first
    | rfl
    | refine List.cons_eq_cons.mpr ⟨congrArg UInt8.ofNat (by omega), ?_⟩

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

/-- A record's field. -/
theorem link_field_layout (name : List Byte) (first : Value) (rest : Fields) :
    field_layout (lift name) (lift first.enc) ++ lift rest.enc = lift (Fields.cons name first rest).enc := by
  rw [field_layout, link_framed_layout, ← lift_append, ← lift_append]
  simp [Fields.enc, List.append_assoc]

theorem link_address_layout (schema table key role : List Byte) :
    address_layout (lift schema) (lift table) (lift key) (lift role) = lift (address.enc (schema, table, key, role)) := by
  simp only [address_layout, link_framed_layout, address, Code.pair, lift_append, List.append_assoc]

theorem link_group_layout (schema table index : List Byte) (scope : List Value) :
    group_layout (lift schema) (lift table) (lift index) ((scope.map value.enc).map lift) =
      lift (group.enc (schema, table, index, scope)) := by
  simp only [group_layout, link_framed_layout, link_many_layout, group, Code.pair, lift_append, List.append_assoc]

theorem link_deadline_layout (ordinal : List Byte) (place : List Byte × List Byte × List Byte × List Byte)
    (armedAt : Option (List Byte)) (minimum : Byte) :
    deadline_layout (lift ordinal) (lift (address.enc place)) (armedAt.map (fun a => lift (armed.enc a))) (byte minimum) =
      lift (deadline.enc (ordinal, place, choice armedAt, [minimum])) := by
  rw [deadline_layout, link_option_layout]
  simp [deadline, Code.pair, lift, fixed, List.append_assoc]

theorem link_cancelled_layout (ordinal : List Byte) (place : List Byte × List Byte × List Byte × List Byte)
    (armedAt : List Byte) :
    cancelled_layout (lift ordinal) (lift (address.enc place)) (lift (armed.enc armedAt)) =
      lift (cancelled.enc (ordinal, place, armedAt)) := by
  simp only [cancelled_layout, cancelled, Code.pair, lift_append, List.append_assoc]
  rfl

theorem link_applied_layout (batch : List Byte) (adds conditions : List (List Byte)) (edits ends erasures denials fences)
    (admission : Option (List Byte)) :
    applied_layout (lift batch) ((adds.map (fixed 12).enc).map lift) ((conditions.map (fixed 12).enc).map lift)
      ((edits.map deadline.enc).map lift) ((ends.map cancelled.enc).map lift) ((erasures.map (fixed 16).enc).map lift)
      ((denials.map group.enc).map lift) ((fences.map (fixed 80).enc).map lift)
      (admission.map (fun a => lift (framed.enc a))) =
      lift (1 :: applied.enc (batch, adds, conditions, edits, ends, erasures, denials, fences, choice admission)) := by
  rw [applied_layout]
  simp only [link_many_layout, link_option_layout, ← lift_append]
  refine (tagged_bytes 1 _).trans (congrArg lift ?_)
  simp only [applied, Code.pair, List.append_assoc]
  rfl

theorem link_refused_layout (code : Byte) : refused_layout (byte code) = lift (outcome.enc (.inr [code])) := by
  rw [refused_layout]
  exact tagged_bytes 2 [code]

theorem link_statement_layout (binding key : List Byte) (o) :
    statement_layout (lift binding) (lift key) (lift (outcome.enc o)) = lift (statement.enc (binding, key, o)) := by
  simp only [statement_layout, link_framed_layout, statement, Code.pair, lift_append, List.append_assoc]
  rfl

/-! ## Values -/

def leafKind : Leaf → ValueKind
  | .null => .Null | .bool => .Bool | .int64 => .Int64 | .float64 => .Float64 | .utf8 => .Utf8 | .binary => .Binary
  | .timestamp => .Timestamp | .id => .Id | .vector => .Vector | .point => .Point | .decimal => .Decimal
  | .geometry => .Geometry

theorem link_kind_layout (kind : Leaf) : kind_layout (leafKind kind) = byte kind.tag := by
  cases kind <;> rfl

def itemsOf : Values → List (List Byte)
  | .nil => []
  | .cons first rest => first.enc :: itemsOf rest

def fieldsOf : Fields → List (List Byte)
  | .nil => []
  | .cons name first rest => (framed.enc name ++ first.enc) :: fieldsOf rest

theorem items_enc : ∀ items : Values, items.enc = (itemsOf items).flatten ∧ items.size = (itemsOf items).length
  | .nil => ⟨rfl, rfl⟩
  | .cons first rest => by
    obtain ⟨bytes, count⟩ := items_enc rest
    simp only [Values.enc, Values.size, itemsOf, List.flatten_cons, List.length_cons, bytes, count, and_self]

theorem fields_enc : ∀ fields : Fields, fields.enc = (fieldsOf fields).flatten ∧ fields.size = (fieldsOf fields).length
  | .nil => ⟨rfl, rfl⟩
  | .cons name first rest => by
    obtain ⟨bytes, count⟩ := fields_enc rest
    simp only [Fields.enc, Fields.size, fieldsOf, List.flatten_cons, List.length_cons, List.append_assoc, bytes, count,
      and_self]

theorem many_bytes (items : List (List Byte)) :
    many_layout (items.map lift) = lift (bigEndian 8 items.length ++ items.flatten) := by
  have h := link_many_layout (fixed 0) items
  simpa [fixed, Code.many, body_flatten] using h

/-- A list value is its kind and its items after their number. -/
theorem list_value (items : Values) :
    tagged_layout (kind_layout .List) (many_layout ((itemsOf items).map lift)) = lift (Value.list items).enc := by
  change tagged_layout (byte 10) _ = _
  rw [many_bytes, tagged_bytes, Value.enc, (items_enc items).1, (items_enc items).2]

/-- A record is its kind and its fields after their number. -/
theorem record_value (fields : Fields) :
    tagged_layout (kind_layout .Struct) (many_layout ((fieldsOf fields).map lift)) = lift (Value.record fields).enc := by
  change tagged_layout (byte 11) _ = _
  rw [many_bytes, tagged_bytes, Value.enc, (fields_enc fields).1, (fields_enc fields).2]

/-- Every other value is its kind and its bytes. -/
theorem leaf_value (kind : Leaf) (bytes : List Byte) :
    tagged_layout (kind_layout (leafKind kind)) (lift (kind.shape.enc bytes)) = lift (Value.leaf kind bytes).enc := by
  rw [link_kind_layout, tagged_bytes, Value.enc]

/-- A counted leaf of single bytes is a framed string. -/
theorem counted_one (bytes : List Byte) : (Shape.counted 1).enc bytes = framed.enc bytes := by
  simp [Shape.enc, framed]

theorem flatten_four : ∀ parts : List (List Byte), (∀ part ∈ parts, part.length = 4) →
    parts.flatten.length = 4 * parts.length
  | [], _ => rfl
  | part :: parts, each => by
    have here := each part List.mem_cons_self
    have rest := flatten_four parts (fun p m => each p (List.mem_cons_of_mem part m))
    simp only [List.flatten_cons, List.length_append, List.length_cons, here, rest]
    omega

/-- A vector's four-byte items after their number are the grammar's counted leaf of width four. -/
theorem counted_four (parts : List (List Byte)) (each : ∀ part ∈ parts, part.length = 4) :
    many_layout (parts.map lift) = lift ((Shape.counted 4).enc parts.flatten) := by
  have count : parts.flatten.length / 4 = parts.length := by
    have := flatten_four parts each
    omega
  rw [many_bytes, Shape.enc, count]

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

theorem link_account_layout (name : List Byte) (incarnation : Option (List Byte)) :
    account_layout (lift name) (incarnation.map lift) =
      lift (3 :: RTDB.Transaction.ReplyHashes.account.enc (name, choice incarnation)) := by
  have tail : option_layout (incarnation.map lift) = lift ((fixed 16).opt.enc (choice incarnation)) :=
    link_option_layout (fixed 16) incarnation
  rw [account_layout, link_framed_layout, tail, ← lift_append]
  exact tagged_bytes 3 _

theorem link_oidc_layout (issuer subject : List Byte) :
    oidc_layout (lift issuer) (lift subject) =
      lift (1 :: RTDB.Transaction.ReplyHashes.oidc.enc (issuer, subject)) := by
  rw [oidc_layout, link_framed_layout, link_framed_layout, ← lift_append]
  exact tagged_bytes 1 _

theorem link_member_layout (cell key : List Byte) :
    member_layout (lift cell) (lift key) = lift (2 :: RTDB.Transaction.ReplyHashes.member.enc (cell, key)) := by
  rw [member_layout, link_framed_layout, ← lift_append]
  exact tagged_bytes 2 _

theorem link_pool_layout (pool key : List Byte) :
    pool_layout (lift pool) (lift key) = lift (RTDB.Transaction.ReplyHashes.credential.enc (.inl pool, key)) := by
  rw [pool_layout, link_framed_layout, ← lift_append]
  exact tagged_bytes 0 _

theorem link_operator_layout (root key : List Byte) :
    operator_layout (lift root) (lift key) = lift (RTDB.Transaction.ReplyHashes.credential.enc (.inr root, key)) := by
  rw [operator_layout, link_framed_layout, ← lift_append]
  exact tagged_bytes 1 _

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
#print axioms list_value
#print axioms record_value
#print axioms production_binds
#print axioms link_receipt_layout
#print axioms link_lead
#print axioms link_message_layout
#print axioms link_commit_layout
#print axioms link_account_layout
#print axioms link_oidc_layout
#print axioms link_member_layout
#print axioms link_pool_layout
#print axioms link_operator_layout
#print axioms link_local_member_layout
#print axioms link_oidc_member_layout
#print axioms link_key_member_layout
#print axioms link_ceiling_layout
#print axioms link_salted_layout
#print axioms link_restricted_layout

end RTDB.Link.decision_encoding
