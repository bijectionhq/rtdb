import Std

/-!
The mask fence of a file publication: an input whose cell mask changed after the job was planned is refused.

Source: `catalog/src/publish.rs`, bound in `shells/owned-mask.json`. `OwnedCells` is the mask of a live file and the
version that last changed it. `TableCat::mask_refusal` compares that version with the publication's `base`.
Production writes no mask. Only a stored mask page brings one into a catalog.
-/

namespace RTDB.Repr.Catalog.InputMask

open Classical

noncomputable section

/-- One live file as its catalog reads it: the cells it answers for and `mask_at`. -/
structure Listing (Cell : Type) where
  owned : Cell → Bool
  maskAt : Option Nat

variable {Cell : Type}

def withMask (entry : Listing Cell) (mask : Cell → Bool) («at» : Nat) : Listing Cell :=
  if mask = entry.owned then entry else { owned := mask, maskAt := some «at» }

inductive PublicationRefusal where
  | inputMaskChanged
  deriving DecidableEq

def publicationRefusal (base : Nat) (entry : Listing Cell) : Option PublicationRefusal :=
  if ∃ stamp, entry.maskAt = some stamp ∧ base < stamp then some .inputMaskChanged else none

theorem changed_mask_refuses_stale_input {entry : Listing Cell} {base «at» : Nat} {mask : Cell → Bool}
    (changed : mask ≠ entry.owned) (stale : base < «at») :
    publicationRefusal base (withMask entry mask «at») = some .inputMaskChanged := by
  have stamped : ∃ stamp, (withMask entry mask «at»).maskAt = some stamp ∧ base < stamp :=
    ⟨«at», by simp [withMask, changed], stale⟩
  simp [publicationRefusal, stamped]

theorem unmasked_input_is_unfenced {entry : Listing Cell} (base : Nat) (unmasked : entry.maskAt = none) :
    publicationRefusal base entry = none := by
  simp [publicationRefusal, unmasked]

end

end RTDB.Repr.Catalog.InputMask
