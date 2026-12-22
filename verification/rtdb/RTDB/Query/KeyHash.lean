import RTDB.Query.Binary64
import RTDB.Query.Operators

set_option autoImplicit false

/-!
# A hash never separates one group

A table of keys skips a row outside the probe's bucket without comparing it. So two keys that the table's equality puts
together must share a hash, or one group becomes two and a join loses a pair.

`Scalar.hash_of_same` is the leaf: a number hashes its value and a byte string its bytes, whatever its type, and that is
all their equality reads. `hash_of_together` carries it through lists and structs at any depth, under either null rule.
`total_perm` is the case of sets, maps and struct fields, whose members hash to a sum.
`raw_bits_separate_one_number` and `types_separate_one_group` are the hashes that fail.

Premises, by reading: the conversion of an integer or decimal to binary64 depends on its value alone, and
`rtdb_columnar::xxhash32` is a function of its bytes.

Rust refinement: `rtdb_query_operators::keys::equality::KeyHash::{scalar, value}` and `fold_member`, beside
`OrderKey::{equality, same_group}`. The numeric form of a float is Verus `float_bits::numeric_classes`.
-/

namespace RTDB.Query.KeyHash

open RTDB.Query.Operators

/-! ## Leaves -/

/-- A present scalar key: a number, a byte string of some type (text, keyword, binary, UUID), or an object id of some
catalog. `ν` is a number as stored, and `value` below is what it denotes. -/
inductive Scalar (ν β : Type) where
  | number (n : ν)
  | bytes (type : Nat) (content : β)
  | reference (kind : Nat) (n : ν)

variable {ν β Q W : Type}

/-- Equality reads a number's value and a byte string's content. An object id equals only one of its own catalog. -/
def Scalar.same [DecidableEq Q] [DecidableEq β] (value : ν → Q) : Scalar ν β → Scalar ν β → Bool
  | .number a, .number b => decide (value a = value b)
  | .bytes _ a, .bytes _ b => decide (a = b)
  | .reference k a, .reference l b => decide (k = l) && decide (value a = value b)
  | .number _, .bytes _ _ => false
  | .number _, .reference _ _ => false
  | .bytes _ _, .number _ => false
  | .bytes _ _, .reference _ _ => false
  | .reference _ _, .number _ => false
  | .reference _ _, .bytes _ _ => false

/-- The hash of a leaf: `word` of a number's value, `raw` of a byte string's content. -/
def Scalar.hash (value : ν → Q) (word : Q → W) (raw : β → W) : Scalar ν β → W
  | .number n => word (value n)
  | .bytes _ content => raw content
  | .reference _ n => word (value n)

theorem Scalar.hash_of_same [DecidableEq Q] [DecidableEq β] (value : ν → Q) (word : Q → W) (raw : β → W)
    (a b : Scalar ν β) (h : Scalar.same value a b = true) : a.hash value word raw = b.hash value word raw := by
  cases a <;> cases b <;> simp_all [Scalar.same, Scalar.hash]

/-! ## Lists and structs -/

variable {α H : Type}

mutual
/-- The hash of a key: `absent` for a NULL, `leaf` for a scalar, and the members of a list folded in order. -/
def hash (absent start : H) (leaf : α → H) (fold : H → H → H) : Nested α → H
  | .absent => absent
  | .atom a => leaf a
  | .list xs => hashAll absent start leaf fold xs start

/-- The members folded onto `acc`. -/
def hashAll (absent start : H) (leaf : α → H) (fold : H → H → H) : List (Nested α) → H → H
  | [], acc => acc
  | x :: xs, acc => hashAll absent start leaf fold xs (fold acc (hash absent start leaf fold x))
end

mutual
/-- Two keys that an equality puts together share a hash, whatever they hold and under either null rule. -/
theorem hash_of_together (nulls : Bool) (absent start : H) (leaf : α → H) (fold : H → H → H) (same : α → α → Bool)
    (coherent : ∀ a b, same a b = true → leaf a = leaf b) :
    ∀ x y : Nested α, together nulls same x y = true →
      hash absent start leaf fold x = hash absent start leaf fold y
  | .absent, .absent, _ => rfl
  | .atom a, .atom b, p => by
    simp only [together] at p
    simp only [hash]
    exact coherent a b p
  | .list xs, .list ys, p => by
    simp only [together] at p
    simp only [hash]
    exact hashAll_of_together nulls absent start leaf fold same coherent xs ys start p
  | .absent, .atom _, p => by simp [together] at p
  | .absent, .list _, p => by simp [together] at p
  | .atom _, .absent, p => by simp [together] at p
  | .atom _, .list _, p => by simp [together] at p
  | .list _, .absent, p => by simp [together] at p
  | .list _, .atom _, p => by simp [together] at p

theorem hashAll_of_together (nulls : Bool) (absent start : H) (leaf : α → H) (fold : H → H → H) (same : α → α → Bool)
    (coherent : ∀ a b, same a b = true → leaf a = leaf b) :
    ∀ (xs ys : List (Nested α)) (acc : H), togetherAll nulls same xs ys = true →
      hashAll absent start leaf fold xs acc = hashAll absent start leaf fold ys acc
  | [], [], _, _ => rfl
  | x :: xs, y :: ys, acc, p => by
    simp only [togetherAll, Bool.and_eq_true] at p
    simp only [hashAll]
    rw [hash_of_together nulls absent start leaf fold same coherent x y p.1]
    exact hashAll_of_together nulls absent start leaf fold same coherent xs ys _ p.2
  | [], _ :: _, _, p => by simp [togetherAll] at p
  | _ :: _, [], _, p => by simp [togetherAll] at p
end

/-! ## Sets, maps and struct fields -/

/-- The sum of the members' hashes, before Rust reduces it to a word. -/
def total : List Nat → Nat
  | [] => 0
  | h :: hs => h + total hs

/-- Members that pair off with equal hashes give one sum, in whatever order each side stores them. -/
theorem total_perm {xs ys : List Nat} (p : List.Perm xs ys) : total xs = total ys := by
  induction p with
  | nil => rfl
  | cons h _ ih => simp only [total, ih]
  | swap a b hs => simp only [total]; omega
  | trans _ _ first second => exact first.trans second

/-! ## Hashes that fail -/

/-- A hash of the raw bits separates the two zeros, which are one number. -/
theorem raw_bits_separate_one_number :
    ∃ a b : Nat, Binary64.numeric a = Binary64.numeric b ∧ a ≠ b := by
  refine ⟨0, 9223372036854775808, ?_, by decide⟩
  simp [Binary64.numeric, Binary64.zero_is_number, Binary64.minus_zero_is_number]

/-- A hash that reads the type of a byte string separates a text from the keyword of the same bytes, which one group
holds. -/
theorem types_separate_one_group (value : Unit → Unit) :
    Scalar.same (β := Unit) value (.bytes 0 ()) (.bytes 1 ()) = true ∧
      (Scalar.bytes 0 () : Scalar Unit Unit) ≠ .bytes 1 () := by
  constructor
  · simp [Scalar.same]
  · intro h
    injection h with types
    exact absurd types (by decide)

end RTDB.Query.KeyHash
