import RTDB.Link.Generated
import RTDB.Recovery.EmbeddedWal

namespace RTDB.Link.embedded_wal

open RTDB.Recovery

theorem link_register_floor (retained recorded through : Nat) :
    register_floor retained recorded through ↔ EmbeddedWal.registerFloor retained recorded through := by
  simp [register_floor, EmbeddedWal.registerFloor]

theorem link_collection_fits (retained recorded requested through trailing : Nat) :
    collection_fits retained recorded requested through trailing ↔
      EmbeddedWal.collectionFits retained recorded requested through trailing := by
  simp [collection_fits, EmbeddedWal.collectionFits, EmbeddedWal.registerFloor, and_assoc, and_left_comm, and_comm]

theorem link_covered (number checkpoint : Nat) :
    covered number checkpoint ↔ EmbeddedWal.covered number checkpoint := by
  simp [covered, EmbeddedWal.covered]

theorem link_follows_frame (previous : Option Nat) (number checkpoint : Nat) :
    follows_frame previous number checkpoint ↔ EmbeddedWal.follows previous number checkpoint := by
  cases previous <;> simp [follows_frame, EmbeddedWal.follows] <;> omega

theorem link_recovered_sequence_spec (previous : Option Nat) (checkpoint : Nat) :
    recovered_sequence_spec previous checkpoint = EmbeddedWal.head previous checkpoint := by
  cases previous <;> simp [recovered_sequence_spec, EmbeddedWal.head] <;> split <;> omega

#print axioms link_register_floor
#print axioms link_collection_fits
#print axioms EmbeddedWal.older_checkpoint_replays_collection
#print axioms link_covered
#print axioms link_follows_frame
#print axioms link_recovered_sequence_spec
#print axioms EmbeddedWal.replay_count

end RTDB.Link.embedded_wal
