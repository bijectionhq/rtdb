import RTDB.Link.Generated
import RTDB.Query.Decorrelate
import RTDB.Query.OuterJoin

namespace RTDB.Link.join_sides

/-- `join_sides::keeps_probe` is `OuterJoin.keepsProbe`. -/
theorem link_keeps_probe (kept : RTDB.Query.OuterJoin.Kept) (buildLeft : Bool) :
    RTDB.Link.join_sides.keeps_probe kept buildLeft = RTDB.Query.OuterJoin.keepsProbe kept buildLeft := by
  cases kept <;> cases buildLeft <;>
    simp [RTDB.Link.join_sides.keeps_probe, RTDB.Link.join_sides.probe_kept, RTDB.Query.OuterJoin.keepsProbe]

/-- `join_sides::tracks_build` is `OuterJoin.tracksBuild`. -/
theorem link_tracks_build (kept : RTDB.Query.OuterJoin.Kept) (buildLeft : Bool) :
    RTDB.Link.join_sides.tracks_build kept buildLeft = RTDB.Query.OuterJoin.tracksBuild kept buildLeft := by
  cases kept <;> cases buildLeft <;>
    simp [RTDB.Link.join_sides.tracks_build, RTDB.Link.join_sides.build_tracked, RTDB.Query.OuterJoin.tracksBuild]

/-- `join_sides::extends_probe` is `OuterJoin.extendsProbe`. -/
theorem link_extends_probe (keeps matched : Bool) :
    RTDB.Link.join_sides.extends_probe keeps matched = RTDB.Query.OuterJoin.extendsProbe keeps matched := by
  cases keeps <;> cases matched <;>
    simp [RTDB.Link.join_sides.extends_probe, RTDB.Query.OuterJoin.extendsProbe]

/-- `join_sides::keeps_member` is `OuterJoin.keepsMember`. -/
theorem link_keeps_member (semi matched : Bool) :
    RTDB.Link.join_sides.keeps_member semi matched = RTDB.Query.OuterJoin.keepsMember semi matched := by
  cases semi <;> cases matched <;>
    simp [RTDB.Link.join_sides.keeps_member, RTDB.Query.OuterJoin.keepsMember]

/-- `join_sides::shares_buckets` is `OuterJoin.sharesBuckets`. -/
theorem link_shares_buckets (build probe : RTDB.Query.OuterJoin.KeyFamily) :
    RTDB.Link.join_sides.shares_buckets build probe = RTDB.Query.OuterJoin.sharesBuckets build probe := by
  cases build <;> cases probe <;>
    simp [RTDB.Link.join_sides.shares_buckets, RTDB.Link.join_sides.family_rank, RTDB.Query.OuterJoin.sharesBuckets]

/-- `join_sides::marked`, the contract of `BuildKeys::membership`, is `OuterJoin.marked`. -/
theorem link_marked (equal : Option Bool) (empty null : Bool) :
    RTDB.Link.join_sides.marked equal empty null = RTDB.Query.OuterJoin.marked equal empty null := by
  rcases equal with _ | _ | _ <;> cases empty <;> cases null <;>
    simp [RTDB.Link.join_sides.marked, RTDB.Query.OuterJoin.marked]

/-- `join_sides::second_match`, the contract of `refuses_match`, is `Decorrelate.refusesMatch`. -/
theorem link_second_match (one : Bool) (held more : Nat) :
    second_match one held more ↔ RTDB.Query.Decorrelate.refusesMatch one held more = true := by
  cases one <;> simp [second_match, RTDB.Query.Decorrelate.refusesMatch] <;> omega

#print axioms link_marked
#print axioms link_shares_buckets
#print axioms link_second_match
#print axioms link_keeps_probe
#print axioms link_keeps_member
#print axioms link_tracks_build
#print axioms link_extends_probe

end RTDB.Link.join_sides
