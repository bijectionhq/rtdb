import RTDB.Core.Values

namespace RTDB.Query.TypedRange

open RTDB.Core.Values (Byte precedes unsignedWord unsigned_word_order_matches_lexicographic_bytes
  flipped_sign_bit_refines_unsigned_long_order)

private def decidePrecedes : (left right : List Byte) → Decidable (precedes left right)
  | [], [] => isFalse id
  | [], _ :: _ => isTrue True.intro
  | _ :: _, [] => isFalse id
  | first :: left, second :: right =>
    letI := decidePrecedes left right
    inferInstanceAs (Decidable (first.val < second.val ∨ (first.val = second.val ∧ precedes left right)))

local instance (left right : List Byte) : Decidable (precedes left right) := decidePrecedes left right

private def bigEndian : Nat → Nat → List Byte
  | 0, _ => []
  | width + 1, word =>
    ⟨word / 256 ^ width % 256, Nat.mod_lt _ (by decide)⟩ :: bigEndian width (word % 256 ^ width)

private theorem big_endian_length (width word : Nat) : (bigEndian width word).length = width := by
  induction width generalizing word with
  | zero => rfl
  | succ width ih => simp only [bigEndian, List.length_cons, ih]

private theorem big_endian_word (width word : Nat) (fits : word < 256 ^ width) :
    unsignedWord (bigEndian width word) = word := by
  induction width generalizing word with
  | zero =>
    change word < 1 at fits
    have zero : word = 0 := by omega
    subst word
    rfl
  | succ width ih =>
    have positive : 0 < (256 : Nat) ^ width := Nat.pow_pos (by decide)
    have high : word / 256 ^ width < 256 :=
      (Nat.div_lt_iff_lt_mul positive).mpr (by simpa only [Nat.pow_succ'] using fits)
    calc
      unsignedWord (bigEndian (width + 1) word) =
          word / 256 ^ width * 256 ^ width + word % 256 ^ width := by
        simp only [bigEndian, unsignedWord, big_endian_length, Nat.mod_eq_of_lt high,
          ih _ (Nat.mod_lt word positive)]
      _ = word := Nat.div_add_mod' word (256 ^ width)

private def signMask : BitVec 64 := 0x8000000000000000#64

def integerPayload (signed : BitVec 64) : List Byte :=
  bigEndian 8 (signed ^^^ signMask).toNat

private theorem integer_payload_word (signed : BitVec 64) :
    unsignedWord (integerPayload signed) = (signed ^^^ signMask).toNat := by
  apply big_endian_word
  have radix : (256 : Nat) ^ 8 = 2 ^ 64 := by decide
  rw [radix]
  exact (signed ^^^ signMask).isLt

theorem integer_payload_order (left right : BitVec 64) :
    precedes (integerPayload left) (integerPayload right) ↔ left.toInt < right.toInt := by
  have sameWidth : (integerPayload left).length = (integerPayload right).length := by
    simp only [integerPayload, big_endian_length]
  rw [← unsigned_word_order_matches_lexicographic_bytes _ _ sameWidth,
    integer_payload_word, integer_payload_word]
  have compared := flipped_sign_bit_refines_unsigned_long_order (left ^^^ signMask) (right ^^^ signMask)
  have decision : decide (left.toInt < right.toInt) =
      decide ((left ^^^ signMask).toNat < (right ^^^ signMask).toNat) := by
    simpa only [signMask, BitVec.xor_assoc, BitVec.xor_self, BitVec.xor_zero,
      BitVec.slt_eq_decide, BitVec.ult_eq_decide] using compared
  exact (decide_eq_decide.mp decision).symm

inductive EntityId where
  | string (utf8 : List Byte)
  | keyword (utf8 : List Byte)
  | integer (bits : BitVec 64)
  | uuid (bytes : Vector Byte 16)
  | binary (bytes : List Byte)

def EntityId.rank : EntityId → Nat
  | .string _ => 0
  | .keyword _ => 1
  | .integer _ => 2
  | .uuid _ => 3
  | .binary _ => 4

def EntityId.tag (id : EntityId) : Byte := ⟨id.rank, by cases id <;> decide⟩

def EntityId.payload : EntityId → List Byte
  | .string utf8 | .keyword utf8 | .binary utf8 => utf8
  | .integer bits => integerPayload bits
  | .uuid bytes => bytes.toList

def EntityId.handleBytes (id : EntityId) : List Byte := id.tag :: id.payload

def EntityId.before (left right : EntityId) : Prop :=
  left.rank < right.rank ∨
    match left, right with
    | .string a, .string b | .keyword a, .keyword b | .binary a, .binary b => precedes a b
    | .integer a, .integer b => a.toInt < b.toInt
    | .uuid a, .uuid b => precedes a.toList b.toList
    | _, _ => False

theorem handle_bytes_order (left right : EntityId) :
    precedes left.handleBytes right.handleBytes ↔ left.before right := by
  change (left.rank < right.rank ∨
    (left.rank = right.rank ∧ precedes left.payload right.payload)) ↔ left.before right
  cases left <;> cases right <;> simp only [EntityId.rank, EntityId.payload, EntityId.before] <;> simp
  exact integer_payload_order _ _

structure Range where
  start : List Byte
  stop : Option (List Byte)

def encodingParts : List Byte → Byte × List Byte
  | [] => (0, [])
  | tag :: payload => (tag, payload)

private def partsBefore (left right : Byte × List Byte) : Prop :=
  left.1.val < right.1.val ∨ (left.1.val = right.1.val ∧ precedes left.2 right.2)

private theorem parts_before_handle (tag : Byte) (payload bound : List Byte) :
    partsBefore (tag, payload) (encodingParts bound) ↔ precedes (tag :: payload) bound := by
  cases bound with
  | nil => cases payload <;> simp [encodingParts, partsBefore, precedes]
  | cons first rest => rfl

def Range.contains (range : Range) (id : EntityId) : Prop :=
  let atOrAbove := fun bound => ¬ partsBefore (id.tag, id.payload) (encodingParts bound)
  atOrAbove range.start ∧
    match range.stop with
    | none => True
    | some stop => ¬ atOrAbove stop

def Range.inHalfOpen (range : Range) (handle : List Byte) : Prop :=
  ¬ precedes handle range.start ∧
    match range.stop with
    | none => True
    | some stop => precedes handle stop

theorem contains_iff_half_open (range : Range) (id : EntityId) :
    range.contains id ↔ range.inHalfOpen id.handleBytes := by
  rcases range with ⟨start, stop⟩
  cases stop with
  | none =>
    exact and_congr (not_congr (parts_before_handle id.tag id.payload start)) Iff.rfl
  | some stop =>
    have upper : (¬ ¬ partsBefore (id.tag, id.payload) (encodingParts stop)) ↔
        precedes id.handleBytes stop := not_not.trans (parts_before_handle id.tag id.payload stop)
    exact and_congr (not_congr (parts_before_handle id.tag id.payload start)) upper

def between (start : EntityId) (stop : Option EntityId) : Option Range :=
  match stop with
  | none => some ⟨start.handleBytes, none⟩
  | some stop =>
    if start.rank = stop.rank ∧ precedes start.handleBytes stop.handleBytes then
      some ⟨start.handleBytes, some stop.handleBytes⟩
    else none

theorem between_refuses_mixed_endpoints (start stop : EntityId) (mixed : start.rank ≠ stop.rank) :
    between start (some stop) = none := by
  simp only [between, mixed, false_and, if_false]

theorem typed_endpoints_membership (id start : EntityId) (stop : Option EntityId) :
    (⟨start.handleBytes, stop.map EntityId.handleBytes⟩ : Range).contains id ↔
      ¬ id.before start ∧ match stop with
      | none => True
      | some stop => id.before stop := by
  rw [contains_iff_half_open]
  cases stop with
  | none => exact and_congr (not_congr (handle_bytes_order id start)) Iff.rfl
  | some stop => exact and_congr (not_congr (handle_bytes_order id start)) (handle_bytes_order id stop)

theorem omitting_sign_flip_reverses_negative_one_and_zero :
    precedes (integerPayload 0xffffffffffffffff#64) (integerPayload 0#64) ∧
      precedes (bigEndian 8 0) (bigEndian 8 0xffffffffffffffff) := by decide_cbv

theorem little_endian_reverses_255_and_256 :
    precedes (integerPayload 255#64) (integerPayload 256#64) ∧
      precedes (integerPayload 256#64).reverse (integerPayload 255#64).reverse := by decide_cbv

theorem length_prefix_reverses_text_order :
    precedes (EntityId.string [97, 97]).handleBytes (EntityId.string [122]).handleBytes ∧
      precedes [0, 1, 122] [0, 2, 97, 97] := by decide_cbv

#print axioms integer_payload_order
#print axioms handle_bytes_order
#print axioms contains_iff_half_open
#print axioms between_refuses_mixed_endpoints
#print axioms typed_endpoints_membership
#print axioms omitting_sign_flip_reverses_negative_one_and_zero
#print axioms little_endian_reverses_255_and_256
#print axioms length_prefix_reverses_text_order

end RTDB.Query.TypedRange
