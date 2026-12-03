import RTDB.Link.Generated
import RTDB.Multi.Activation

namespace RTDB.Link.activation

open RTDB.Multi.Activation

theorem link_can_publish (authorized : Bool) (source base : Nat) :
    can_publish authorized source base ↔ canPublish authorized source base := by
  cases authorized <;> simp [can_publish, canPublish]

end RTDB.Link.activation
