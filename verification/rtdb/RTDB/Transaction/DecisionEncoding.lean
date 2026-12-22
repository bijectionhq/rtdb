import RTDB.Core.Values

set_option autoImplicit false
set_option warningAsError true

/-!
# A decision commitment binds everything it is given

`rtdb_typed::submit::decision::commitment` (rust/crates/typed/src/submit/decision.rs) hashes one byte string, its
`layout::encoding` of the binding, the receipt key and the outcome. `statement` is that byte string's grammar, written from the
Rust source with the same parts in the same order. `encoding_binds` says that two statements with one encoding are one
statement, so a commitment binds every field unless the hash collides (`commitment_binds`).

A `Code` is an encoding whose end can be found: whatever follows it, the value and the rest are determined. Codes are
closed under pairs, options, tagged sums and counted lists, so the grammar is one by construction.

The Verus area `decision_encoding` proves that `encoding` writes exactly the layout stated in `decision/layout.rs`, and the
link area `decision_encoding` equates that layout with `statement`, part for part. What is taken from the libraries that
define them is that a string's bytes, a float's bits, an id's bytes and a map's entries lose nothing (`decision/leaf.rs`).
-/

namespace RTDB.Transaction.DecisionEncoding

open RTDB.Core.Values (Byte bigEndian big_endian_length big_endian_word unsignedWord)

/-- An encoding with a recognizable end, for the values `ok` admits. -/
structure Code (α : Type) where
  enc : α → List Byte
  ok : α → Prop
  sep : ∀ a b x y, ok a → ok b → enc a ++ x = enc b ++ y → a = b ∧ x = y

variable {α β : Type}

/-- `n` bytes whose number the reader knows. -/
def fixed (n : Nat) : Code (List Byte) where
  enc a := a
  ok a := a.length = n
  sep _ _ _ _ ha hb h := List.append_inj h (ha.trans hb.symm)

theorem word_sep {m n : Nat} {x y : List Byte} (hm : m < 256 ^ 8) (hn : n < 256 ^ 8)
    (h : bigEndian 8 m ++ x = bigEndian 8 n ++ y) : m = n ∧ x = y := by
  have split := List.append_inj h ((big_endian_length 8 m).trans (big_endian_length 8 n).symm)
  have same := congrArg unsignedWord split.1
  rw [big_endian_word 8 m hm, big_endian_word 8 n hn] at same
  exact ⟨same, split.2⟩

/-- A byte string after its length (`Framing::bytes`). -/
def framed : Code (List Byte) where
  enc a := bigEndian 8 a.length ++ a
  ok a := a.length < 256 ^ 8
  sep a b x y ha hb h := by
    have flat : bigEndian 8 a.length ++ (a ++ x) = bigEndian 8 b.length ++ (b ++ y) := by
      simpa only [List.append_assoc] using h
    obtain ⟨same, rest⟩ := word_sep ha hb flat
    exact List.append_inj rest same

def Code.pair (f : Code α) (g : Code β) : Code (α × β) where
  enc p := f.enc p.1 ++ g.enc p.2
  ok p := f.ok p.1 ∧ g.ok p.2
  sep a b x y ha hb h := by
    have flat : f.enc a.1 ++ (g.enc a.2 ++ x) = f.enc b.1 ++ (g.enc b.2 ++ y) := by
      simpa only [List.append_assoc] using h
    obtain ⟨one, rest⟩ := f.sep _ _ _ _ ha.1 hb.1 flat
    obtain ⟨two, tail⟩ := g.sep _ _ _ _ ha.2 hb.2 rest
    exact ⟨Prod.ext one two, tail⟩

def sumEnc (t u : Byte) (f : Code α) (g : Code β) : α ⊕ β → List Byte
  | .inl a => t :: f.enc a
  | .inr b => u :: g.enc b

def sumOk (f : Code α) (g : Code β) : α ⊕ β → Prop
  | .inl a => f.ok a
  | .inr b => g.ok b

/-- One of two values after the tag that says which. -/
def Code.either (t u : Byte) (distinct : t ≠ u) (f : Code α) (g : Code β) : Code (α ⊕ β) where
  enc := sumEnc t u f g
  ok := sumOk f g
  sep a b x y ha hb h := by
    cases a with
    | inl a =>
      cases b with
      | inl b =>
        have parts := List.cons.inj (show t :: (f.enc a ++ x) = t :: (f.enc b ++ y) from h)
        obtain ⟨same, tail⟩ := f.sep a b x y ha hb parts.2
        exact ⟨congrArg Sum.inl same, tail⟩
      | inr b => exact absurd (List.cons.inj (show t :: (f.enc a ++ x) = u :: (g.enc b ++ y) from h)).1 distinct
    | inr a =>
      cases b with
      | inl b => exact absurd (List.cons.inj (show u :: (g.enc a ++ x) = t :: (f.enc b ++ y) from h)).1 distinct.symm
      | inr b =>
        have parts := List.cons.inj (show u :: (g.enc a ++ x) = u :: (g.enc b ++ y) from h)
        obtain ⟨same, tail⟩ := g.sep a b x y ha hb parts.2
        exact ⟨congrArg Sum.inr same, tail⟩

/-- An absent value is the tag 0, a present one follows the tag 1. -/
def Code.opt (f : Code α) : Code (List Byte ⊕ α) := Code.either 0 1 (by decide) (fixed 0) f

def body (f : Code α) : List α → List Byte
  | [] => []
  | a :: rest => f.enc a ++ body f rest

theorem body_sep (f : Code α) : ∀ (as bs : List α) (x y : List Byte), as.length = bs.length →
    (∀ a ∈ as, f.ok a) → (∀ b ∈ bs, f.ok b) → body f as ++ x = body f bs ++ y → as = bs ∧ x = y
  | [], [], _, _, _, _, _, h => ⟨rfl, h⟩
  | [], _ :: _, _, _, n, _, _, _ => by simp at n
  | _ :: _, [], _, _, n, _, _, _ => by simp at n
  | a :: as, b :: bs, x, y, n, ha, hb, h => by
    have flat : f.enc a ++ (body f as ++ x) = f.enc b ++ (body f bs ++ y) := by
      simpa only [body, List.append_assoc] using h
    obtain ⟨one, rest⟩ := f.sep a b _ _ (ha a List.mem_cons_self) (hb b List.mem_cons_self) flat
    obtain ⟨more, tail⟩ := body_sep f as bs x y (Nat.succ.inj n)
      (fun c m => ha c (List.mem_cons_of_mem a m)) (fun c m => hb c (List.mem_cons_of_mem b m)) rest
    exact ⟨by rw [one, more], tail⟩

/-- The items after their number (`many_layout`). -/
def Code.many (f : Code α) : Code (List α) where
  enc as := bigEndian 8 as.length ++ body f as
  ok as := as.length < 256 ^ 8 ∧ ∀ a ∈ as, f.ok a
  sep as bs x y ha hb h := by
    have flat : bigEndian 8 as.length ++ (body f as ++ x) = bigEndian 8 bs.length ++ (body f bs ++ y) := by
      simpa only [List.append_assoc] using h
    obtain ⟨same, rest⟩ := word_sep ha.1 hb.1 flat
    exact body_sep f as bs x y same ha.2 hb.2 rest

/-! ## Column values -/

/-- The kinds of value without values inside. -/
inductive Leaf where
  | null | bool | int64 | float64 | utf8 | binary | timestamp | id | vector | point | decimal | geometry
  deriving DecidableEq

def Leaf.tag : Leaf → Byte
  | .null => 0 | .bool => 1 | .int64 => 2 | .float64 => 3 | .utf8 => 4 | .binary => 5 | .timestamp => 6 | .id => 7
  | .vector => 8 | .point => 9 | .decimal => 12 | .geometry => 13

theorem Leaf.tag_inj {a b : Leaf} (h : a.tag = b.tag) : a = b := by
  cases a <;> cases b <;> first | rfl | exact absurd h (by decide)

theorem Leaf.not_list (a : Leaf) : a.tag ≠ 10 := by cases a <;> decide

theorem Leaf.not_record (a : Leaf) : a.tag ≠ 11 := by cases a <;> decide

/-- A leaf's bytes: a known number of them, or items of `width` bytes after their number. -/
inductive Shape where
  | known (bytes : Nat)
  | counted (width : Nat)

def Leaf.shape : Leaf → Shape
  | .null => .known 0 | .bool => .known 1 | .int64 | .float64 | .timestamp => .known 8 | .point => .known 16
  | .decimal => .known 17 | .utf8 | .binary | .id | .geometry => .counted 1 | .vector => .counted 4

def Shape.enc : Shape → List Byte → List Byte
  | .known _, bytes => bytes
  | .counted width, bytes => bigEndian 8 (bytes.length / width) ++ bytes

def Shape.ok : Shape → List Byte → Prop
  | .known n, bytes => bytes.length = n
  | .counted width, bytes => bytes.length / width < 256 ^ 8 ∧ bytes.length = width * (bytes.length / width)

theorem Shape.sep (s : Shape) (a b x y : List Byte) (ha : s.ok a) (hb : s.ok b)
    (h : s.enc a ++ x = s.enc b ++ y) : a = b ∧ x = y := by
  cases s with
  | known n => exact (fixed n).sep a b x y ha hb h
  | counted width =>
    have flat : bigEndian 8 (a.length / width) ++ (a ++ x) = bigEndian 8 (b.length / width) ++ (b ++ y) := by
      simpa only [Shape.enc, List.append_assoc] using h
    obtain ⟨same, rest⟩ := word_sep ha.1 hb.1 flat
    exact List.append_inj rest (by rw [ha.2, hb.2, same])

mutual
/-- `rtdb_typed::model::Value`, each leaf by its bytes. -/
inductive Value where
  | leaf (kind : Leaf) (bytes : List Byte)
  | list (items : Values)
  | record (fields : Fields)

inductive Values where
  | nil
  | cons (first : Value) (rest : Values)

inductive Fields where
  | nil
  | cons (name : List Byte) (first : Value) (rest : Fields)
end

mutual
def Value.size : Value → Nat
  | .leaf _ _ => 0
  | .list items => items.size
  | .record fields => fields.size

/-- The number of items. -/
def Values.size : Values → Nat
  | .nil => 0
  | .cons _ rest => rest.size + 1

def Fields.size : Fields → Nat
  | .nil => 0
  | .cons _ _ rest => rest.size + 1
end

mutual
/-- `value_bytes`. -/
def Value.enc : Value → List Byte
  | .leaf kind bytes => kind.tag :: kind.shape.enc bytes
  | .list items => 10 :: (bigEndian 8 items.size ++ items.enc)
  | .record fields => 11 :: (bigEndian 8 fields.size ++ fields.enc)

def Values.enc : Values → List Byte
  | .nil => []
  | .cons first rest => first.enc ++ rest.enc

def Fields.enc : Fields → List Byte
  | .nil => []
  | .cons name first rest => framed.enc name ++ (first.enc ++ rest.enc)
end

mutual
def Value.ok : Value → Prop
  | .leaf kind bytes => kind.shape.ok bytes
  | .list items => items.size < 256 ^ 8 ∧ items.ok
  | .record fields => fields.size < 256 ^ 8 ∧ fields.ok

def Values.ok : Values → Prop
  | .nil => True
  | .cons first rest => first.ok ∧ rest.ok

def Fields.ok : Fields → Prop
  | .nil => True
  | .cons name first rest => framed.ok name ∧ first.ok ∧ rest.ok
end

mutual
theorem Value.sep : ∀ (a b : Value) (x y : List Byte), a.ok → b.ok → a.enc ++ x = b.enc ++ y → a = b ∧ x = y
  | .leaf j as, .leaf k bs, x, y, ha, hb, h => by
    simp only [Value.enc, List.cons_append] at h
    simp only [Value.ok] at ha hb
    obtain ⟨tag, rest⟩ := List.cons.inj h
    have same := Leaf.tag_inj tag
    subst same
    obtain ⟨bytes, tail⟩ := j.shape.sep as bs x y ha hb rest
    exact ⟨by rw [bytes], tail⟩
  | .leaf j _, .list _, _, _, _, _, h => by
    simp only [Value.enc, List.cons_append] at h
    exact absurd (List.cons.inj h).1 j.not_list
  | .leaf j _, .record _, _, _, _, _, h => by
    simp only [Value.enc, List.cons_append] at h
    exact absurd (List.cons.inj h).1 j.not_record
  | .list _, .leaf k _, _, _, _, _, h => by
    simp only [Value.enc, List.cons_append] at h
    exact absurd (List.cons.inj h).1.symm k.not_list
  | .list as, .list bs, x, y, ha, hb, h => by
    simp only [Value.enc, List.cons_append, List.append_assoc] at h
    simp only [Value.ok] at ha hb
    obtain ⟨same, rest⟩ := word_sep ha.1 hb.1 (List.cons.inj h).2
    obtain ⟨items, tail⟩ := Values.sep as bs x y same ha.2 hb.2 rest
    exact ⟨by rw [items], tail⟩
  | .list _, .record _, _, _, _, _, h => by
    simp only [Value.enc, List.cons_append] at h
    exact absurd (List.cons.inj h).1 (by decide)
  | .record _, .leaf k _, _, _, _, _, h => by
    simp only [Value.enc, List.cons_append] at h
    exact absurd (List.cons.inj h).1.symm k.not_record
  | .record _, .list _, _, _, _, _, h => by
    simp only [Value.enc, List.cons_append] at h
    exact absurd (List.cons.inj h).1 (by decide)
  | .record as, .record bs, x, y, ha, hb, h => by
    simp only [Value.enc, List.cons_append, List.append_assoc] at h
    simp only [Value.ok] at ha hb
    obtain ⟨same, rest⟩ := word_sep ha.1 hb.1 (List.cons.inj h).2
    obtain ⟨fields, tail⟩ := Fields.sep as bs x y same ha.2 hb.2 rest
    exact ⟨by rw [fields], tail⟩

theorem Values.sep : ∀ (as bs : Values) (x y : List Byte), as.size = bs.size → as.ok → bs.ok →
    as.enc ++ x = bs.enc ++ y → as = bs ∧ x = y
  | .nil, .nil, _, _, _, _, _, h => by
    simp only [Values.enc, List.nil_append] at h
    exact ⟨rfl, h⟩
  | .nil, .cons _ _, _, _, n, _, _, _ => by simp [Values.size] at n
  | .cons _ _, .nil, _, _, n, _, _, _ => by simp [Values.size] at n
  | .cons a as, .cons b bs, x, y, n, ha, hb, h => by
    simp only [Values.enc, List.append_assoc] at h
    simp only [Values.ok] at ha hb
    simp only [Values.size] at n
    obtain ⟨one, rest⟩ := Value.sep a b _ _ ha.1 hb.1 h
    obtain ⟨more, tail⟩ := Values.sep as bs x y (Nat.succ.inj n) ha.2 hb.2 rest
    exact ⟨by rw [one, more], tail⟩

theorem Fields.sep : ∀ (as bs : Fields) (x y : List Byte), as.size = bs.size → as.ok → bs.ok →
    as.enc ++ x = bs.enc ++ y → as = bs ∧ x = y
  | .nil, .nil, _, _, _, _, _, h => by
    simp only [Fields.enc, List.nil_append] at h
    exact ⟨rfl, h⟩
  | .nil, .cons _ _ _, _, _, n, _, _, _ => by simp [Fields.size] at n
  | .cons _ _ _, .nil, _, _, n, _, _, _ => by simp [Fields.size] at n
  | .cons m a as, .cons k b bs, x, y, n, ha, hb, h => by
    simp only [Fields.enc, List.append_assoc] at h
    simp only [Fields.ok] at ha hb
    simp only [Fields.size] at n
    obtain ⟨name, first⟩ := framed.sep m k _ _ ha.1 hb.1 h
    obtain ⟨one, rest⟩ := Value.sep a b _ _ ha.2.1 hb.2.1 first
    obtain ⟨more, tail⟩ := Fields.sep as bs x y (Nat.succ.inj n) ha.2.2 hb.2.2 rest
    exact ⟨by rw [name, one, more], tail⟩
end

def value : Code Value := ⟨Value.enc, Value.ok, Value.sep⟩

/-! ## The statement -/

/-- A row deadline's address: schema, table, row key and role. -/
abbrev address := framed.pair (framed.pair (framed.pair framed))

/-- An armed deadline: its time and its event id. -/
abbrev armed := fixed 24

/-- An edited deadline: the mutation's ordinal, the address, the armed deadline and the minimum arm. -/
abbrev deadline := (fixed 4).pair (address.pair (armed.opt.pair (fixed 1)))

abbrev cancelled := (fixed 4).pair (address.pair armed)

/-- A denied fit group: schema, table, index and scope. -/
abbrev group := framed.pair (framed.pair (framed.pair value.many))

/-- An applied outcome: the arm with the batch digest, the add results of the arm and of the condition (ordinal and delta),
the edited and the cancelled deadlines, the erasure ids, the denied groups, the fences (namespace, key, value and the
version that raised it) and the write admission. -/
abbrev applied :=
  (fixed 33).pair ((fixed 12).many.pair ((fixed 12).many.pair (deadline.many.pair (cancelled.many.pair
    ((fixed 16).many.pair (group.many.pair ((fixed 80).many.pair framed.opt)))))))

/-- Applied under tag 1, or refused under tag 2 with the class. -/
abbrev outcome := Code.either 1 2 (by decide) applied (fixed 1)

/-- What `commitment` hashes after its domain: the salt with the request digest, the receipt key and the outcome. -/
abbrev statement := (fixed 64).pair (framed.pair outcome)

/-- A code determines its value. -/
theorem Code.binds (f : Code α) {a b : α} (ha : f.ok a) (hb : f.ok b) (h : f.enc a = f.enc b) : a = b :=
  (f.sep a b [] [] ha hb (by rw [h])).1

/-- Two statements with one encoding are one statement. -/
theorem encoding_binds {a b} (ha : statement.ok a) (hb : statement.ok b) (h : statement.enc a = statement.enc b) : a = b :=
  statement.binds ha hb h

/-- A commitment binds the salt, the request, the key and the outcome, unless the hash collides on the two strings that
were hashed. This is the clause `NoCollision.decision` of Bijection's `ReplyEvidence`, from one about bytes. -/
theorem commitment_binds {D : Type} (hash : List Byte → D) (domain : List Byte) {a b}
    (free : hash (domain ++ statement.enc a) = hash (domain ++ statement.enc b) →
      domain ++ statement.enc a = domain ++ statement.enc b)
    (ha : statement.ok a) (hb : statement.ok b)
    (h : hash (domain ++ statement.enc a) = hash (domain ++ statement.enc b)) : a = b :=
  encoding_binds ha hb (List.append_cancel_left (free h))

/-- The receipt key hashes the principal's 32 bytes, a zero and the retry key, so it binds both. This is the clause
`NoCollision.receipt` (`rtdb_typed::submit::receipt_key`). -/
theorem receipt_input_binds {p q k l : List Byte} (hp : p.length = 32) (hq : q.length = 32)
    (h : p ++ (0 :: k) = q ++ (0 :: l)) : p = q ∧ k = l := by
  obtain ⟨principal, rest⟩ := List.append_inj h (hp.trans hq.symm)
  exact ⟨principal, (List.cons.inj rest).2⟩

/-- Control: two byte strings written without their lengths do not bind where the first ends. -/
theorem unframed_collides : ∃ a b : List Byte × List Byte, a ≠ b ∧ a.1 ++ a.2 = b.1 ++ b.2 :=
  ⟨([1], []), ([], [1]), by decide, rfl⟩

end RTDB.Transaction.DecisionEncoding
