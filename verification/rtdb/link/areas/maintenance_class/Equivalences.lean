import RTDB.Link.Generated
import RTDB.Recovery.Image

namespace RTDB.Link.maintenance_class

theorem link_remaining_checkpoint_records (prepared announced : Bool) :
    remaining_checkpoint_records prepared announced = RTDB.Recovery.Image.remainingCheckpointRecords prepared announced := by
  rfl

end RTDB.Link.maintenance_class
