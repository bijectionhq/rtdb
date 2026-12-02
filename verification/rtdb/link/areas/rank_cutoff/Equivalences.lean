import RTDB.Link.Generated
import RTDB.Query.RankCutoff

namespace RTDB.Link.rank_cutoff

open RTDB.Query.RankCutoff

private theorem keys_agree (bits : Nat) : score_key bits = scoreKey bits := rfl

private theorem lower_bound_agrees (bound : Option Nat) (score : Nat) :
    bound_is_lower bound score ↔ boundIsLower bound score := by
  cases bound with
  | none => simp [bound_is_lower, boundIsLower]
  | some bits =>
    rw [bound_is_lower, boundIsLower, keys_agree]
    cases scoreKey bits <;> simp

private theorem uuid_loses_agrees (bound : Option (Nat × Option Nat)) (score iid : Nat) :
    uuid_bound_loses bound score iid ↔ uuidBoundLoses bound score iid := by
  cases bound with
  | none => simp [uuid_bound_loses, uuidBoundLoses]
  | some bound =>
    obtain ⟨bits, first⟩ := bound
    unfold uuid_bound_loses uuidBoundLoses
    simp only [keys_agree]
    cases scoreKey bits <;> cases first <;> simp

theorem link_can_stop (kth : Nat) (pending unread : Option Nat) :
    can_stop kth pending unread ↔ canStop kth pending unread := by
  rw [can_stop, canStop, keys_agree]
  cases scoreKey kth <;> simp [lower_bound_agrees]

theorem link_can_stop_with_uuid (kth iid : Nat) (pending unread : Option (Nat × Option Nat)) :
    can_stop_with_uuid kth iid pending unread ↔ canStopWithUuid kth iid pending unread := by
  rw [can_stop_with_uuid, canStopWithUuid, keys_agree]
  cases scoreKey kth <;> simp [uuid_loses_agrees]

end RTDB.Link.rank_cutoff
