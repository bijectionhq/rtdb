import RTDB.Link.Generated
import RTDB.Read.AlignedFrame

namespace RTDB.Link.aligned_frame

open RTDB.Read

theorem link_is_empty_spec (cursor : Nat) (rows : List AlignedFrame.Row) :
    is_empty_spec rows.length ↔ (AlignedFrame.directory cursor rows).length = 0 := by
  rw [AlignedFrame.directory_length]
  unfold is_empty_spec
  omega

theorem link_aligned_spec (stop : Nat) :
    aligned_spec stop = AlignedFrame.advance stop := by
  exact (AlignedFrame.aligned_end stop).symm

theorem link_payload_spec (cursor : Nat) (rows : List AlignedFrame.Row) :
    payload_spec rows.length = 16 + (AlignedFrame.directory cursor rows).length := by
  simp only [payload_spec, AlignedFrame.directory_length]

theorem link_epoch_end_spec (stop limit : Nat) :
    epoch_end_spec (aligned_spec stop) limit ↔ AlignedFrame.epochFits stop limit := by
  rw [link_aligned_spec]
  exact AlignedFrame.epoch_room stop limit

#print axioms link_is_empty_spec
#print axioms link_aligned_spec
#print axioms link_payload_spec
#print axioms link_epoch_end_spec

end RTDB.Link.aligned_frame
