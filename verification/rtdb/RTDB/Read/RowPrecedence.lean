import Std

/-! A reader can encounter the erases of one row in different orders across files.
The floor is the newest erase by system time, transaction bucket and ordinal.
A put tied with that floor stays hidden. -/

set_option autoImplicit false

namespace RTDB.Read.RowPrecedence

def later (heldTime : Int) (heldBucket heldOrdinal : Nat)
    (time : Int) (bucket ordinal : Nat) : Prop :=
  heldTime < time ∨ (time = heldTime ∧
    (heldBucket < bucket ∨ (bucket = heldBucket ∧ heldOrdinal < ordinal)))

structure Stamp where
  time : Int
  bucket : Nat
  ordinal : Nat

def Above (put floor : Stamp) : Prop :=
  later floor.time floor.bucket floor.ordinal put.time put.bucket put.ordinal

instance (put floor : Stamp) : Decidable (Above put floor) := by
  unfold Above later
  infer_instance

def newest (held candidate : Stamp) : Stamp :=
  if Above candidate held then candidate else held

theorem same_transaction (time : Int) (bucket a b : Nat) :
    later time bucket a time bucket b ↔ a < b := by
  simp [later]

theorem survives_step (put held candidate : Stamp) :
    Above put (newest held candidate) ↔ Above put held ∧ Above put candidate := by
  unfold newest
  split <;> unfold Above later at * <;> omega

/-- Every surviving put is strictly beyond every erase, regardless of ties between sources. -/
theorem survives_fold (put held : Stamp) (erases : List Stamp) :
    Above put (erases.foldl newest held) ↔ Above put held ∧ ∀ erase ∈ erases, Above put erase := by
  induction erases generalizing held with
  | nil => simp
  | cons erase rest ih =>
      rw [List.foldl_cons, ih, survives_step]
      simp [and_assoc]

/-- A second visit to one file or a different traversal order leaves the same visible contents. -/
theorem same_survivors (put held : Stamp) (xs ys : List Stamp)
    (same : ∀ erase, erase ∈ xs ↔ erase ∈ ys) :
    Above put (xs.foldl newest held) ↔ Above put (ys.foldl newest held) := by
  rw [survives_fold, survives_fold]
  simp only [same]

#print axioms same_transaction
#print axioms survives_fold
#print axioms same_survivors

end RTDB.Read.RowPrecedence
