import RTDB.Link.Generated
import RTDB.Recovery.Cover
import RTDB.Recovery.CheckpointReadback

set_option linter.unusedSimpArgs false

/-! The native checkpoint readback: the per-announcement placement of
`tx::replay::checkpoint::select`, the object name, image and metadata checks of
`fold-persisted::catalog::roots::open`, and the warm digest comparison of
`tx::replay::anchor::readback`. Digests enter as their 32-byte views. -/

namespace RTDB.Link.checkpoint_readback

open RTDB.Recovery

theorem link_placement (predecessor target through announced : Nat) :
    placement predecessor target through announced =
      Cover.Opening.place predecessor target through announced := by
  unfold placement Cover.Opening.place
  by_cases above : target < through
  · simp [above]
  by_cases below : through < predecessor
  · simp [above, below]
  by_cases same : through = predecessor
  · simp [above, below, same]
  · simp [above, below, same]

theorem link_names_publication (seq through : Nat) (stored expected : Vector UInt8 32) :
    names_publication seq through stored expected ↔
      CheckpointReadback.namesPublication seq through stored.toList expected.toList = true := by
  simp only [names_publication, CheckpointReadback.namesPublication, CheckpointReadback.topPage,
    decide_eq_true_eq]
  constructor <;> rintro ⟨named, same⟩ <;> exact ⟨by omega, same⟩

theorem link_same_image (observedTop observedFold top fold : Vector UInt8 32) :
    same_image observedTop observedFold top fold ↔
      CheckpointReadback.sameImage observedTop.toList observedFold.toList top.toList fold.toList = true := by
  simp [same_image, CheckpointReadback.sameImage]

theorem link_covered_head (applied frontier : Nat) (recorded published : Int) :
    covered_head applied frontier recorded published ↔
      CheckpointReadback.coveredHead applied frontier recorded published = true := by
  simp [covered_head, CheckpointReadback.coveredHead]

theorem link_digest_match (held : Option (Vector UInt8 32)) (observed : Vector UInt8 32) :
    digest_match held observed =
      CheckpointReadback.digestMatch (held.map Vector.toList) observed.toList := by
  cases held <;> simp [digest_match, CheckpointReadback.digestMatch]

#print axioms link_placement
#print axioms link_names_publication
#print axioms link_same_image
#print axioms link_covered_head
#print axioms link_digest_match

end RTDB.Link.checkpoint_readback
