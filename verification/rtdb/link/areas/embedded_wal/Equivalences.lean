import RTDB.Link.Generated
import RTDB.Recovery.EmbeddedWal

namespace RTDB.Link.embedded_wal

open RTDB.Recovery

theorem link_covered (number checkpoint : Nat) :
    covered number checkpoint ↔ EmbeddedWal.covered number checkpoint := by
  simp [covered, EmbeddedWal.covered]

theorem link_follows_frame (previous : Option Nat) (number checkpoint : Nat) :
    follows_frame previous number checkpoint ↔ EmbeddedWal.follows previous number checkpoint := by
  cases previous <;> simp [follows_frame, EmbeddedWal.follows] <;> omega

theorem link_recovered_sequence_spec (previous : Option Nat) (checkpoint : Nat) :
    recovered_sequence_spec previous checkpoint = EmbeddedWal.head previous checkpoint := by
  cases previous <;> simp [recovered_sequence_spec, EmbeddedWal.head] <;> split <;> omega

#print axioms link_covered
#print axioms link_follows_frame
#print axioms link_recovered_sequence_spec
#print axioms EmbeddedWal.replay_count

end RTDB.Link.embedded_wal
