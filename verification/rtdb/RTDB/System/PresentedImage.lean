import RTDB.System.Compose.ImageChain
import RTDB.System.WriterReplacement

set_option autoImplicit false

/-!
# The images that RTDB presents, on the native execution

`Backed.images` and `WriterReplacement.RtdbOwes.images` say that the image of each checkpoint folds to the
digest that the checkpoint carries. This file derives both from `ImageChain.Consumed`, which is what the
fold compares before it certifies (`ImageEnd::admits`). The records come from a verified page
(`Consumed.packet`), or from the writer's own acknowledged group (`Consumed.acknowledged`).

`ImageChain.consumed_exactly` is not used. It takes a chain step with no collision on any input. The execution
has `ChainInjective`, which speaks only of the inputs that the run hashed, and Logkeeper shows that no digest
of fixed width meets the stronger form (`no_chain_injective_bool`). The digest alone is enough here:
Logkeeper compares it with the log under `ChainInjective` and `Compared` (`Inv.verified_agree`).

In the model a checkpoint's `root` is the image as a function from positions to records. `Folded.above` says
that this function has the records that the fold took, and `Folded.below` that the image it started from
folds to the digest it started on. For the image of an empty database that digest is `d0`.

Lean was not run on this file.
-/

namespace RTDB.System.PresentedImage

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.ReplacedWriter (Calls ImageFolds)
open Compose.ImageChain (chain Consumed)

variable {W R D X S : Type} {H : ChainHash D R} {d0 : D}

/-- The fold that made the image of `c` started from the image `parent` at `start` and took `seen`. -/
structure Folded (H : ChainHash D R) (d0 : D) (step : S → R → S) (c : Checkpoint D R) (start : Nat)
    (base : D) (parent state : S) (seen : List R) : Prop where
  below : chainTo H d0 c.root start = base
  above : ∀ i r, seen[i]? = some r → c.root (start + i + 1) = r
  consumed : Consumed H.step base step parent start seen state ⟨c.through, c.chain⟩

/-- The chain over a list is the chain over the positions that hold it. -/
theorem chain_at (H : ChainHash D R) (d0 : D) (f : Nat → R) :
    ∀ (seen : List R) (start : Nat), (∀ i r, seen[i]? = some r → f (start + i + 1) = r) →
      chain H.step (chainTo H d0 f start) seen = chainTo H d0 f (start + seen.length)
  | [], _, _ => rfl
  | r :: rest, start, holds => by
    have first : f (start + 1) = r := holds 0 r (by simp)
    have more := chain_at H d0 f rest (start + 1) (by
      intro i x there
      have next := holds (i + 1) x (by simpa using there)
      rw [show start + 1 + i + 1 = start + (i + 1) + 1 by omega]
      exact next)
    show chain H.step (H.step (chainTo H d0 f start) r) rest = _
    rw [← first, List.length_cons, show start + (rest.length + 1) = start + 1 + rest.length by omega]
    exact more

/-- **IMAGES for one checkpoint.** -/
theorem Folded.folds {step : S → R → S} {c : Checkpoint D R} {start : Nat} {base : D} {parent state : S}
    {seen : List R} (folded : Folded H d0 step c start base parent state seen) : ImageFolds H d0 c := by
  have position : start + seen.length = c.through := folded.consumed.position
  have digest : chain H.step base seen = c.chain := folded.consumed.digest
  have whole := chain_at H d0 c.root seen start folded.above
  rw [folded.below, position] at whole
  exact whole.symm.trans digest

/-- An image that folds to its digest is what `RtdbOwes.images` asks for: its own records are the log. -/
theorem owes_of_folds {calls : Calls Nat W R D X} (folds : ∀ c, calls.presented c → ImageFolds H d0 c) :
    WriterReplacement.RtdbOwes H d0 calls where
  images := by
    intro c shown
    have image : chainTo H d0 c.root c.through = c.chain := folds c shown
    have made := Compose.ReplacedWriter.Roots.next (H := H) (d0 := d0)
      (.birth c.root) (Agree.refl c.root 0) c.through
    have whole := made.whole
    rw [Nat.zero_add] at whole
    rw [Nat.zero_add, ← whole, image] at made
    exact ⟨c.root, made, Agree.refl _ _⟩

#print axioms chain_at
#print axioms Folded.folds
#print axioms owes_of_folds

end RTDB.System.PresentedImage
