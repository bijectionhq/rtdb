import RTDB.Link.Generated
import RTDB.Core.History.Time
import RTDB.System.Compose.WriterClock

/-! `tx/src/model/granted.rs` `covers_time`, which `GrantedTime::covers` is, `fold-persisted/src/meta/clock.rs` `later`, the
contract of `latest`, `predecessor` and `grant_predecessor`, and `fold-persisted/src/persisted/basis_head.rs` `trailing`, the
contract of `trailing_time`, are Lean `History.Time.covers`, `History.Time.later` and `WriterClock.trailing`. -/

namespace RTDB.Link.batch_clock

open RTDB.System.Compose

def answeringOf : WriterClock.Answering → TrailingTime
  | .restore => .Restore
  | .head => .Head
  | .index => .Index

theorem link_covers_time (granted prior : Option Int) :
    covers_time granted prior ↔ RTDB.Core.History.Time.covers granted prior := by
  cases prior <;> cases granted <;> simp [covers_time, RTDB.Core.History.Time.covers]

theorem link_later (left right : Option Int) :
    later left right = RTDB.Core.History.Time.later left right := by
  cases left with
  | none => cases right <;> simp [later, RTDB.Core.History.Time.later]
  | some a => cases right with
    | none => simp [later, RTDB.Core.History.Time.later]
    | some b => by_cases low : b ≤ a <;> simp [later, RTDB.Core.History.Time.later, low]

theorem link_trailing (newest : Nat) (marker : Option Nat) (committedBefore belowRoot : Bool) :
    trailing newest marker committedBefore belowRoot =
      answeringOf (WriterClock.trailing newest marker committedBefore belowRoot) := by
  cases marker with
  | none => cases belowRoot <;> simp [trailing, WriterClock.trailing, answeringOf]
  | some marked =>
    by_cases past : newest ≤ marked <;> cases committedBefore <;> cases belowRoot <;>
      simp [trailing, WriterClock.trailing, answeringOf, past]

#print axioms link_covers_time
#print axioms link_later
#print axioms link_trailing

end RTDB.Link.batch_clock
