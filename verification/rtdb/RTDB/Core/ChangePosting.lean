import Std

set_option autoImplicit false

/-!
# Mandatory typed change posting

The change index stores the row identity, including on deletion and erasure.
The constructor is characterized by the postcondition of the Rust row entry
producer, independently of any seek or conflict judgment.
-/

namespace RTDB.Core.ChangePosting

abbrev Bytes := List UInt8

def ordered : Bytes → Bytes
  | [] => [0, 1]
  | b :: rest => if b = 0 then 0 :: 255 :: ordered rest else b :: ordered rest

def unsigned : Nat → Nat → Bytes
  | 0, _ => []
  | n + 1, p => unsigned n (p / 256) ++ [UInt8.ofNat (p % 256)]

def stamp := unsigned 8

def key (place : Bytes) (position : Nat) (id : Bytes) : Bytes :=
  ordered place ++ (stamp position ++ id)

variable {Table : Type}

structure Put (Table : Type) where
  index : Table
  key : Bytes
  row : Bytes
  place : Bytes

def make (changes : Table) (place : Bytes) (position : Nat) (id storageKey : Bytes) : Put Table :=
  ⟨changes, key place position id, storageKey, place⟩

def published (changes : Table) (place : Bytes) (position : Nat) (id storageKey : Bytes)
    (index : Table) (posted row atPlace : Bytes) : Prop :=
  (⟨index, posted, row, atPlace⟩ : Put Table) = make changes place position id storageKey

theorem published_iff (changes : Table) (place : Bytes) (position : Nat) (id storageKey : Bytes)
    (index : Table) (posted row atPlace : Bytes) :
    published changes place position id storageKey index posted row atPlace ↔
      index = changes ∧ posted = key place position id ∧ row = storageKey ∧ atPlace = place := by
  simp [published, make]

end RTDB.Core.ChangePosting
