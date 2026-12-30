import RTDB.Link.Generated
import RTDB.Reclaim.WriterOpening

namespace RTDB.Link.writer_opening

theorem link_opening_requires (floor : Nat) (installed : Option Nat) (position : Nat) :
    opening_requires floor installed position ↔
      RTDB.Reclaim.WriterOpening.required floor installed position := by
  unfold opening_requires RTDB.Reclaim.WriterOpening.required
  by_cases zero : floor = 0
  · simp [zero]
  · simp [zero] <;> omega

#print axioms link_opening_requires
#print axioms RTDB.Reclaim.WriterOpening.both_bases
#print axioms RTDB.Reclaim.WriterOpening.without_image

theorem link_stage_root_spec {T : Type} [Nonempty T] (root : Nat × T) (head : Nat) :
    stage_root_spec root head = RTDB.Reclaim.WriterOpening.staging root head := by
  by_cases future : head < root.1
  · simp [stage_root_spec, RTDB.Reclaim.WriterOpening.staging, future, Nat.not_le.mpr future]
  · simp [stage_root_spec, RTDB.Reclaim.WriterOpening.staging, future, Nat.le_of_not_gt future]

#print axioms link_stage_root_spec
#print axioms RTDB.Reclaim.WriterOpening.staged_exactly
#print axioms RTDB.Reclaim.WriterOpening.at_the_head
#print axioms RTDB.Reclaim.WriterOpening.no_catalog_substitution

end RTDB.Link.writer_opening
