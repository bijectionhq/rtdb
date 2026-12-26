import RTDB.Link.Generated
import RTDB.Query.Decorrelate
import RTDB.Query.OuterJoin

namespace RTDB.Link.join_sides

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

def presentRank : KeyReader → Option Nat
  | .Null => none
  | .Bool => some 1
  | .I8 | .I16 | .I32 | .I64 | .F32 | .F64 => some 2
  | .Text => some 10
  | .Bytes => some 11

theorem link_reader_fits (reader : KeyReader) (family : RTDB.Query.OuterJoin.KeyFamily) :
    reader_fits reader family ↔ RTDB.Query.OuterJoin.readerFits (presentRank reader) family := by
  cases reader <;> cases family <;>
    simp [reader_fits, reader_rank, in_family, presentRank,
      RTDB.Query.OuterJoin.readerFits, RTDB.Query.OuterJoin.inFamily] <;> decide

/-- `join_sides::shares_buckets` is `OuterJoin.sharesBuckets`. -/
theorem link_shares_buckets (build probe : RTDB.Query.OuterJoin.KeyFamily) :
    RTDB.Link.join_sides.shares_buckets build probe = RTDB.Query.OuterJoin.sharesBuckets build probe := by
  cases build <;> cases probe <;>
    simp [RTDB.Link.join_sides.shares_buckets, RTDB.Link.join_sides.family_rank, RTDB.Query.OuterJoin.sharesBuckets]

theorem link_initial_build (empty null : Bool) :
    initial_build empty null ↔ (empty, null) = RTDB.Query.OuterJoin.initialBuild := by
  cases empty <;> cases null <;> simp [initial_build, RTDB.Query.OuterJoin.initialBuild]

theorem link_extend_build (held added empty null : Bool) :
    extend_build held added empty null ↔ (empty, null) = RTDB.Query.OuterJoin.extendBuild held added := by
  cases held <;> cases added <;> cases empty <;> cases null <;>
    simp [extend_build, RTDB.Query.OuterJoin.extendBuild]

/-- `join_sides::marked`, the contract of `BuildKeys::membership`, is `OuterJoin.marked`. -/
theorem link_marked (equal : Option Bool) (empty null : Bool) :
    RTDB.Link.join_sides.marked equal empty null = RTDB.Query.OuterJoin.marked equal empty null := by
  rcases equal with _ | _ | _ <;> cases empty <;> cases null <;>
    simp [RTDB.Link.join_sides.marked, RTDB.Query.OuterJoin.marked]

/-- `join_sides::second_match`, the contract of `refuses_match`, is `Decorrelate.refusesMatch`. -/
theorem link_second_match (one : Bool) (held more : Nat) :
    second_match one held more ↔ RTDB.Query.Decorrelate.refusesMatch one held more = true := by
  cases one <;> simp [second_match, RTDB.Query.Decorrelate.refusesMatch] <;> omega

#print axioms link_reader_fits
#print axioms link_initial_build
#print axioms link_extend_build
#print axioms link_marked
#print axioms link_shares_buckets
#print axioms link_second_match
#print axioms link_keeps_member
#print axioms link_extends_probe

end RTDB.Link.join_sides
