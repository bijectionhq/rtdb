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

theorem link_sparse_frontier (version through : Nat) :
    sparse_frontier version through = CheckpointReadback.sparseFrontier version through := by
  by_cases same : version = through <;> simp [sparse_frontier, CheckpointReadback.sparseFrontier, same]

theorem link_read_frontier (stored : Option Nat) (through : Nat) :
    read_frontier stored through = CheckpointReadback.readFrontier stored through := by
  cases stored <;> rfl

#print axioms link_sparse_frontier
#print axioms link_read_frontier

theorem link_has_tail (remaining : Nat) :
    has_tail remaining ↔ CheckpointReadback.hasTail remaining := by
  simp [has_tail, CheckpointReadback.hasTail]

/-- A pruning-only tail still consumes its three tags and opens at the position of the page. -/
theorem tail_readback (version through pruningBytes : Nat) :
    (has_tail (CheckpointReadback.tailBytes (sparse_frontier version through) pruningBytes) ↔
      version ≠ through ∨ pruningBytes ≠ 0) ∧
    read_frontier (sparse_frontier version through) through = version := by
  rw [link_has_tail, link_read_frontier, link_sparse_frontier]
  exact ⟨CheckpointReadback.tail_present _ _ _, CheckpointReadback.frontier_readback _ _⟩

#print axioms link_has_tail
#print axioms tail_readback

theorem link_top_in_space (seq : Nat) (database space : Vector UInt8 32) :
    top_in_space seq database space ↔ CheckpointReadback.topInSpace seq database.toList space.toList = true := by
  rw [CheckpointReadback.topInSpace, decide_eq_true_eq]
  unfold top_in_space CheckpointReadback.topPage
  by_cases same : database.toList = space.toList <;> simp [same] <;> omega

#print axioms link_top_in_space

theorem link_names_publication (seq through : Nat) (stored expected : Vector UInt8 32) :
    names_publication seq through stored expected ↔
      CheckpointReadback.namesPublication seq through stored.toList expected.toList = true := by
  rw [CheckpointReadback.namesPublication, decide_eq_true_eq]
  unfold names_publication CheckpointReadback.topPage
  by_cases same : stored.toList = expected.toList <;> simp [same] <;> omega

theorem link_same_image (observedTop observedFold top fold : Vector UInt8 32) :
    same_image observedTop observedFold top fold ↔
      CheckpointReadback.sameImage observedTop.toList observedFold.toList top.toList fold.toList = true := by
  simp [same_image, CheckpointReadback.sameImage]

theorem link_covered_head (applied frontier : Nat) (recorded published : Int) :
    covered_head applied frontier recorded published ↔
      CheckpointReadback.coveredHead applied frontier recorded published = true := by
  simp [covered_head, CheckpointReadback.coveredHead]

theorem link_admits_masking (own named through : Nat) :
    admits_masking own named through ↔ CheckpointReadback.admitsMasking own named through = true := by
  simp [admits_masking, CheckpointReadback.admitsMasking]

theorem link_digest_match (held : Option (Vector UInt8 32)) (observed : Vector UInt8 32) :
    digest_match held observed =
      CheckpointReadback.digestMatch (held.map Vector.toList) observed.toList := by
  cases held <;> simp [digest_match, CheckpointReadback.digestMatch]

#print axioms link_names_publication
#print axioms link_same_image
#print axioms link_covered_head
#print axioms link_admits_masking
#print axioms link_digest_match
#print axioms CheckpointReadback.opening_image
#print axioms CheckpointReadback.selected_replay

end RTDB.Link.checkpoint_readback
