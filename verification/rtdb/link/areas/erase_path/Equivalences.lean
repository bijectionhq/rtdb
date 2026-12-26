import RTDB.Link.Generated
import RTDB.Erase.Hold

namespace RTDB.Link.erase_path

open RTDB.Erase

def waitOf : EraseHold → Hold.Wait
  | .Open => .free
  | .Held deadline => .dated deadline
  | .UntilDecided => .unbounded

def memberOf : Seen → Hold.Member
  | .Pending deadline => .pending deadline
  | .Erased => .erased
  | .Other => .other

theorem link_decision_spec (mayErase decided : Bool) :
    memberOf (decision_spec mayErase decided) = Hold.decision mayErase decided := by
  cases mayErase <;> cases decided <;> simp [decision_spec, Hold.decision, memberOf]

theorem link_next_spec (prior : EraseHold) (seen : Seen) :
    waitOf (next_spec prior seen) = Hold.advance (waitOf prior) (memberOf seen) := by
  cases seen with
  | Erased => rfl
  | Other => rfl
  | Pending deadline =>
    cases deadline with
    | none => rfl
    | some proposed =>
      cases prior with
      | Open => rfl
      | UntilDecided => rfl
      | Held old =>
        simp only [next_spec, memberOf, Hold.advance, waitOf]
        split <;> simp only [waitOf] <;> apply congrArg Hold.Wait.dated <;> omega

theorem link_append_may_witness (allowed waits erases : Bool) :
    append_may_witness allowed waits erases ↔ Hold.MayAppend allowed waits erases := by
  cases allowed <;> cases waits <;> cases erases <;> simp [append_may_witness, Hold.MayAppend]

#print axioms link_decision_spec
#print axioms link_next_spec
#print axioms link_append_may_witness
#print axioms Hold.missed_erase_preserves_hold
#print axioms Hold.another_refusal_preserves_hold
#print axioms Hold.unbounded_needs_decision

end RTDB.Link.erase_path
