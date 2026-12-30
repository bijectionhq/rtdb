import RTDB.Link.Generated
import RTDB.Reclaim.SegmentArchive

namespace RTDB.Link.segment_archive

open RTDB.Reclaim

#print axioms SegmentArchive.a_page_answers_with_all_its_seals
#print axioms SegmentArchive.an_empty_page_preserves_the_keeper_error

theorem link_same_pack (first last start stop id : Nat) :
    same_pack first last start stop ↔ SegmentArchive.SamePack first last id start stop id := by
  simp [same_pack, SegmentArchive.SamePack]

theorem link_previous_position (cursor before : Nat) :
    previous_position cursor before = SegmentArchive.predecessor cursor before := by
  simp [previous_position, SegmentArchive.predecessor]

theorem link_needs_page (cursor through limit : Nat) :
    needs_page cursor through limit ↔ SegmentArchive.NeedsPage cursor through limit := by
  simp [needs_page, SegmentArchive.NeedsPage]

theorem link_pack_budget (first next used limit : Nat) (bounded : limit < 2 ^ 64) :
    pack_budget first next used limit = SegmentArchive.packBudget first next used limit := by
  unfold pack_budget SegmentArchive.packBudget
  by_cases eligible : first ≤ next ∧ used < limit
  · have cast : (limit : Int) - (used : Int) = ((limit - used : Nat) : Int) := by omega
    have small : limit - used < 2 ^ 64 := by omega
    simp [eligible.1, eligible.2, cast, clipUnsigned_nat 64 _ small]
  · simp [eligible]

#print axioms link_same_pack
#print axioms link_previous_position
#print axioms link_needs_page
#print axioms link_pack_budget
#print axioms SegmentArchive.page_admission
#print axioms SegmentArchive.retry_descends

end RTDB.Link.segment_archive
