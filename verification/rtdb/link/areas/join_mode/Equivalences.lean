import RTDB.Link.Generated
import RTDB.Query.OuterJoin

/-! The one table of the typed join modes. `typed/src/query/join_mode.rs` answers for each mode, and
`RTDB.Query.OuterJoin.mode_rows` says that the answers give the four joins. -/

namespace RTDB.Link.join_mode

def kindOf : Mode → RTDB.Query.OuterJoin.JoinKind
  | .Inner => .inner
  | .Left => .left
  | .Semi => .semi
  | .Anti => .anti

/-- `join_mode::shows_right` is `JoinKind.showsRight`. -/
theorem link_shows_right (mode : Mode) :
    shows_right mode = RTDB.Query.OuterJoin.JoinKind.showsRight (kindOf mode) := by
  cases mode <;> simp [shows_right, right_shown, kindOf, RTDB.Query.OuterJoin.JoinKind.showsRight]

/-- `join_mode::left_alone` is `JoinKind.standsAlone`. -/
theorem link_left_alone (mode : Mode) (matched : Bool) :
    left_alone mode matched = RTDB.Query.OuterJoin.JoinKind.standsAlone (kindOf mode) matched := by
  cases mode <;> cases matched <;>
    simp [left_alone, stands_alone, kindOf, RTDB.Query.OuterJoin.JoinKind.standsAlone]

#print axioms link_shows_right
#print axioms link_left_alone

end RTDB.Link.join_mode
