import RTDB.Link.Generated
import RTDB.System.Multi.NativeOpening

/-! The reference an owned root is published under. `fold-persisted/src/catalog/readback.rs`
`reference_agrees` is the decision `durable_roots::ColdImage::check_reference` takes on every owned
root (writer encoding and recovery decoding); it is Lean `NativeOpening.referenceAgrees`, from which
`ColdImageReference.ofAgrees` builds the `ColdImageReference` that `Protected.emitted` rests on. -/

namespace RTDB.Link.cold_image_reference

theorem link_reference_agrees (namesRoot : Bool) (ownThrough through cpThrough cpMasking masking : Nat) :
    reference_agrees namesRoot ownThrough through cpThrough cpMasking masking ↔
      RTDB.System.Multi.NativeOpening.referenceAgrees namesRoot ownThrough through cpThrough cpMasking masking =
        true := by
  cases namesRoot <;>
    simp [reference_agrees, RTDB.System.Multi.NativeOpening.referenceAgrees, and_assoc]

#print axioms link_reference_agrees

end RTDB.Link.cold_image_reference
