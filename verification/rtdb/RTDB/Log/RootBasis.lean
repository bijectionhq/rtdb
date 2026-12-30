import RTDB.Log.Contract
import Logkeeper.Ideal.Chain

/-!
# What a root of a database is exact over

`rust/crates/fold-persisted/src/durable_roots/basis.rs` and `rust/crates/fold-persisted/src/durable_roots/origin.rs`.
Logkeeper stores the digest of a root and nothing of its origin, so RTDB keeps the origin beside the root.
A birth stands at position zero of its own log, whatever it inherits.
A fork child therefore takes the image of its parent's root and neither the position nor the chain of that root.

| Model | Rust |
| --- | --- |
| `RootBasis` | `durable_roots::RootBasis` |
| `installedFields` | `installed_fields` reads the log cursor and digest and `RootCut::from_cursor` records them together |
| `ownCheckpoint`, `parent`, `cut` | `own`, `parent` and `through` project the source and local position |

A checkpoint is its position and its chain here. The certificates in it are Logkeeper's to verify.
-/

namespace RTDB.Log.RootBasis

open _root_.Logkeeper.Ideal (ChainHash chainTo)

/-- The digest names the installed bytes, independently of the chain at the cursor. -/
def installedFields {B H : Type} (cursor : B × Nat) (digest : H) : B × Nat × H :=
  (cursor.1, cursor.2, digest)

theorem installed_fields_identify_root {B H : Type} (one two : B × Nat) (h k : H) :
    installedFields one h = installedFields two k ↔ one = two ∧ h = k := by
  cases one
  cases two
  simp [installedFields, and_assoc]

structure Checkpoint (D : Type) where
  through : Nat
  chain : D
  deriving DecidableEq, Repr

inductive RootBasis (D C : Type) where
  /-- The birth of a database that inherits nothing. -/
  | empty
  /-- A parked or flushed root of this database. -/
  | checkpoint (own : Checkpoint D)
  /-- The birth of a child on the root that `parent` proves. -/
  | fork (parent : Checkpoint D)
  /-- The end of a database whose keepers lost the segment above the durable point, which is empty when nothing was stored. -/
  | lost (durable : Option (Checkpoint D)) (certificate : C)
  deriving DecidableEq, Repr

variable {D C R : Type}

def ownCheckpoint : RootBasis D C → Option (Checkpoint D)
  | .checkpoint own => some own
  | .lost durable _ => durable
  | .empty | .fork _ => none

def parent : RootBasis D C → Option (Checkpoint D)
  | .fork parent => some parent
  | .empty | .checkpoint _ | .lost _ _ => none

/-- Where a root on this basis stands in the log of its database. `zero` is the chain of an empty log. -/
def cut (zero : D) (basis : RootBasis D C) : Nat × D :=
  match ownCheckpoint basis with
  | some own => (own.through, own.chain)
  | none => (0, zero)

theorem a_birth_stands_at_zero (zero : D) (proven : Checkpoint D) :
    cut zero (.empty : RootBasis D C) = (0, zero) ∧ cut zero (.fork proven : RootBasis D C) = (0, zero) :=
  ⟨rfl, rfl⟩

/-- The cut of a birth is the chain of its own empty log, whatever its records become. -/
theorem a_birth_reaches_its_cut (H : ChainHash D R) (zero : D) (root : Nat → R) (proven : Checkpoint D) :
    chainTo H zero root (cut zero (.fork proven : RootBasis D C)).1 = (cut zero (.fork proven : RootBasis D C)).2 :=
  rfl

/-- The cut of a child does not say which root it was born on. Only the basis does. -/
theorem a_cut_does_not_name_the_parent (zero : D) (one two : Checkpoint D) :
    cut zero (.fork one : RootBasis D C) = cut zero (.fork two : RootBasis D C) ∧
      (parent (.fork one : RootBasis D C) = parent (.fork two : RootBasis D C) → one = two) :=
  ⟨rfl, fun same => Option.some.inj same⟩

/-- No basis stands on a checkpoint of its own log and on one of a parent. -/
theorem a_parent_leaves_no_own_checkpoint (basis : RootBasis D C) (proven : Checkpoint D)
    (inherits : parent basis = some proven) : ownCheckpoint basis = none := by
  cases basis with
  | fork _ => rfl
  | empty => cases inherits
  | checkpoint _ => cases inherits
  | lost _ _ => cases inherits

theorem a_parent_leaves_the_local_log_empty (zero : D) (basis : RootBasis D C) (proven : Checkpoint D)
    (inherits : parent basis = some proven) : cut zero basis = (0, zero) := by
  simp [cut, a_parent_leaves_no_own_checkpoint basis proven inherits]

theorem an_own_checkpoint_is_the_cut (zero : D) (basis : RootBasis D C) (own : Checkpoint D)
    (stands : ownCheckpoint basis = some own) : cut zero basis = (own.through, own.chain) := by
  simp [cut, stands]

/-- A loss above an empty durable point leaves a root at zero. -/
theorem a_loss_of_everything_stands_at_zero (zero : D) (certificate : C) :
    cut zero (.lost none certificate) = (0, zero) := rfl

/-- A child that took its parent's position would claim records that its log never held. -/
theorem inheriting_the_position_control :
    cut 0 (.fork ⟨9, 5⟩ : RootBasis Nat Nat) ≠ (9, 5) := by
  decide

end RTDB.Log.RootBasis
