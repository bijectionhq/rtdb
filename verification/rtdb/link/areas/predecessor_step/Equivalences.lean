import RTDB.Link.Generated
import RTDB.Transaction.Predecessor

namespace RTDB.Link.predecessor_step

open RTDB.Transaction

theorem link_ends_in_spec (expiry basis : Int) (through : Option Int) :
    ends_in_spec expiry basis through ↔ Predecessor.expired expiry basis through := by
  cases through <;> simp [ends_in_spec, Predecessor.expired]

def editOf : Predecessor.Edit → EditAt
  | .before => .Before
  | .told pos => .Told pos
  | .ahead => .Ahead
  | .untold => .Untold

theorem link_edit_at_spec (atPos : Option Nat) (time : Int) (basis : Nat) (clock : Int) (latest : Nat) :
    edit_at_spec atPos time basis clock latest = editOf (Predecessor.locate atPos time basis clock latest) := by
  cases atPos with
  | none =>
    by_cases earlier : clock ≤ time <;> simp [edit_at_spec, Predecessor.locate, editOf, earlier]
  | some pos =>
    by_cases future : latest < pos <;> by_cases seen : pos ≤ basis <;>
      simp [edit_at_spec, Predecessor.locate, editOf, future, seen]

variable {E : Type} [Nonempty E]

theorem link_is_closed_spec (ledgers : Except E Bool) (marked : Bool) :
    is_closed_spec ledgers marked = Predecessor.withMarker ledgers marked := by
  cases marked <;> simp [is_closed_spec, Predecessor.withMarker]

theorem link_closed_unit_spec (ledgers : Except E Bool) (read : Except E (Option Bool)) :
    closed_unit_spec ledgers read = Predecessor.unitAnswer ledgers read := by
  cases ledgers with
  | ok closed =>
    cases closed <;> cases read with
    | error reason => simp [closed_unit_spec, Predecessor.unitAnswer]
    | ok told =>
      cases told with
      | none => simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]
      | some marked => cases marked <;> simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]
  | error reason =>
    cases read with
    | error refusal => simp [closed_unit_spec, Predecessor.unitAnswer]
    | ok told =>
      cases told with
      | none => simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]
      | some marked => cases marked <;> simp [closed_unit_spec, Predecessor.unitAnswer, link_is_closed_spec]

def copiedOf : Predecessor.CopyAction → Copied
  | .conflict => .Contradicted
  | .held => .Held
  | .take here => .Taken here

theorem link_copied_spec (own prior : Option Bool) (absent : Bool) :
    copied_spec own prior absent = copiedOf (Predecessor.copyAction own prior absent) := by
  rcases own with _ | (_ | _) <;> rcases prior with _ | (_ | _) <;>
    cases absent <;> simp [copied_spec, copiedOf, Predecessor.copyAction]

#print axioms link_copied_spec
#print axioms link_is_closed_spec
#print axioms link_closed_unit_spec
#print axioms link_edit_at_spec
#print axioms link_ends_in_spec

end RTDB.Link.predecessor_step
