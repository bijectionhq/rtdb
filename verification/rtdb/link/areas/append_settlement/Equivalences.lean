import RTDB.Link.Generated
import RTDB.Log.Settle

/-! What a seat concludes for one retained claim. `log/src/seat/settlement.rs` `judge_spec`, the contract of `judge` in
Verus area `append_settlement`, is Lean `RTDB.Log.Settle.judgeClaim`. The enums map one to one. -/

namespace RTDB.Link.append_settlement

open RTDB.Log

def seenOf : Settle.Seen → Seen
  | .live through => .Live through
  | .rolled => .Rolled

def foundOf : Settle.Found → Found
  | .admitted => .Admitted
  | .excluded => .Excluded
  | .lost covered => .Lost covered
  | .contradicted => .Contradicted
  | .unread => .Unread

def judgedOf : Settle.Judged → Judged
  | .agrees => .Agrees
  | .contradicts => .Contradicts
  | .fenced => .Fenced
  | .unsettled => .Unsettled

theorem link_judge_spec (acknowledged : Bool) (last : Nat) (seen : Settle.Seen) (found : Settle.Found) :
    judge_spec acknowledged last (seenOf seen) (foundOf found) =
      judgedOf (Settle.judgeClaim acknowledged last seen found) := by
  cases found <;> cases seen <;> cases acknowledged <;>
    simp only [judge_spec, Settle.judgeClaim, seenOf, foundOf] <;>
    (repeat' split) <;> first | rfl | simp_all

#print axioms link_judge_spec

end RTDB.Link.append_settlement
