import RTDB.Link.Generated
import RTDB.Log.PacketPath

namespace RTDB.Link.packet_path

open RTDB.Log

theorem link_overlap_count (held links : Nat) :
    overlap_count held links = PacketPath.overlapCount held links := by
  unfold overlap_count PacketPath.overlapCount
  split <;> omega

theorem link_path_balance (scanned retired left supplied : Nat) :
    path_balance scanned retired left supplied ↔ PacketPath.pathBalance scanned retired left supplied :=
  eq_comm

theorem link_roll_visits (between : Nat) :
    roll_visits between = PacketPath.rollVisits between := by
  rfl

theorem link_rejected_at (inspected total : Nat) :
    rejected_at inspected total ↔ PacketPath.rejectedAt inspected total :=
  (PacketPath.rejection_index inspected total).symm

theorem link_has_genesis (wire suffix : Nat) :
    has_genesis wire suffix ↔ PacketPath.hasGenesis wire suffix :=
  (PacketPath.genesis_iff wire suffix).symm

#print axioms link_overlap_count
#print axioms link_path_balance
#print axioms link_roll_visits
#print axioms link_rejected_at
#print axioms link_has_genesis

end RTDB.Link.packet_path
