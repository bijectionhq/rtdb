import RTDB.Link.Generated
import RTDB.Log.KeeperRound

namespace RTDB.Link.keeper_round

open RTDB.Log

theorem link_can_ask_spec (cell domain pool : Bool) (bound requested : Nat) :
    can_ask_spec cell domain pool bound requested ↔ KeeperRound.asker cell domain pool bound requested := by
  simp [can_ask_spec, KeeperRound.asker, and_assoc]

theorem link_refuting_keeper (keeper : Nat) (answered : Bool) :
    refuting_keeper keeper answered = KeeperRound.refutingKeeper keeper answered := by
  cases answered <;> rfl

theorem link_recorded_release_spec (outstanding : Option Bool) (recorded : Bool) :
    recorded_release_spec outstanding recorded = KeeperRound.settle outstanding recorded := by
  cases outstanding with
  | none => cases recorded <;> rfl
  | some answered => cases answered <;> cases recorded <;> rfl

theorem link_issued_ms (stored observed : Nat) :
    issued_ms stored observed ↔ KeeperRound.sameIssue stored observed := by
  rfl

theorem link_open_genesis (stored requested : Nat) (sameDatabase : Bool) :
    open_genesis stored requested sameDatabase ↔ KeeperRound.openGenesis stored requested sameDatabase := by
  rfl

theorem link_request_member (member repeated : Bool) :
    request_member member repeated ↔ KeeperRound.request member repeated := by
  cases repeated <;> simp [request_member, KeeperRound.request]

theorem link_complete_round (requested received : Nat) (ordered : Bool) :
    complete_round requested received ordered ↔ KeeperRound.complete requested received ordered := by
  rfl

theorem link_in_scope (dutyHere dropHere : Bool) (named erased : Nat) :
    in_scope dutyHere dropHere named erased ↔ KeeperRound.scope dutyHere dropHere named erased := by
  simp [in_scope, KeeperRound.scope, and_assoc]

theorem link_same_duty (db segment members issue : Bool) :
    same_duty db segment members issue ↔ KeeperRound.sameDuty db segment members issue := by
  simp [same_duty, KeeperRound.sameDuty, and_assoc]

#print axioms link_can_ask_spec
#print axioms link_refuting_keeper
#print axioms link_recorded_release_spec
#print axioms link_issued_ms
#print axioms link_open_genesis
#print axioms link_request_member
#print axioms link_complete_round
#print axioms link_in_scope
#print axioms link_same_duty

end RTDB.Link.keeper_round
