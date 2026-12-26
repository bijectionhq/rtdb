import RTDB.Link.Generated
import RTDB.System.Compose.ImageChain

/-! The end of an image. `log/src/segment_log/image_end.rs` decides whether a packet continues the one before it and
whether a checkpoint names the packets that a fold took. `RTDB.System.Compose.ImageChain` states what both give the
fold: `Consumed.named` and `next_opens`. -/

namespace RTDB.Link.image_end

open RTDB.System.Compose

abbrev endOf (e : PacketEnd) : ImageChain.End (Vector UInt8 32) := ⟨e.segment, e.last, e.chain⟩

abbrev startOf (s : PacketStart) : ImageChain.Start (Vector UInt8 32) :=
  ⟨s.last, match s.opens with
    | .Fresh => none
    | .Of segment chain => some (segment, chain)⟩

theorem link_continues_spec (last : PacketEnd) (start : PacketStart) (prior : PacketEnd) :
    continues_spec last start prior <-> ImageChain.continues (endOf last) (startOf start) (endOf prior) = true := by
  obtain ⟨at_, opens⟩ := start
  cases opens <;> simp [continues_spec, ImageChain.continues, Vector.toList_inj]

theorem link_names_spec (last : PacketEnd) (segment base through : Nat) (chain : Vector UInt8 32) :
    names_spec last segment base through chain <->
      ImageChain.names (endOf last) segment base through chain = true := by
  by_cases same : segment = last.segment <;>
    simp [names_spec, ImageChain.names, same, Vector.toList_inj]

theorem link_follow_empty_spec (base through named candidate : Nat) :
    follow_empty_spec base through named candidate ↔
      ImageChain.followEmpty base through named candidate = true := by
  simp only [follow_empty_spec, ImageChain.followEmpty, decide_eq_true_eq] <;> omega

#print axioms link_follow_empty_spec
#print axioms link_continues_spec
#print axioms link_names_spec

end RTDB.Link.image_end
