import RTDB.Erase.Keys
import RTDB.Link.Generated

namespace RTDB.Link.key_state

theorem link_creation_tag (tag : Nat) :
    creation_tag tag = RTDB.Erase.Keys.creation_tag tag := by
  rcases tag with _ | (_ | remaining)
  all_goals simp [creation_tag, RTDB.Erase.Keys.creation_tag, RTDB.Erase.Keys.decode_state,
    RTDB.Erase.Keys.create]

theorem link_destruction_tag (tag : Nat) :
    destruction_tag tag = RTDB.Erase.Keys.destruction_tag tag := by
  rcases tag with _ | (_ | remaining)
  all_goals simp [destruction_tag, RTDB.Erase.Keys.destruction_tag, RTDB.Erase.Keys.decode_state,
    RTDB.Erase.Keys.destroy]

end RTDB.Link.key_state
