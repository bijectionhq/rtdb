import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

namespace RTDB.Link.token_of_statement

open RTDB.Query

private def visibilityOf : ExplicitSession.AwaitVisibility → Named
  | .absent => .Absent
  | .hidden => .Hidden
  | .readable => .Readable

theorem link_await_token_db_visibility_spec (present same authorized : Bool) :
    await_token_db_visibility_spec present same authorized =
      visibilityOf (ExplicitSession.awaitVisibility present same authorized) := by
  cases present <;> cases same <;> cases authorized <;>
    simp [await_token_db_visibility_spec, visibilityOf, ExplicitSession.awaitVisibility]

theorem link_floor_named_spec (visibility : ExplicitSession.AwaitVisibility) (highest : Option Int) :
    floor_named_spec (visibilityOf visibility) highest =
      ExplicitSession.awaitedPosition visibility highest := by
  cases visibility <;> simp [floor_named_spec, visibilityOf, ExplicitSession.awaitedPosition]

theorem link_lets_go_spec (undone : Bool) (refused : Option Nat) (held : Nat) :
    lets_go_spec undone refused held ↔ ExplicitSession.releasesFloor undone refused held := by
  simp [lets_go_spec, ExplicitSession.releasesFloor, and_comm]

#print axioms link_await_token_db_visibility_spec
#print axioms link_floor_named_spec
#print axioms link_lets_go_spec

private def asksOf : ExplicitSession.TokenRequest → Asks
  | .absent => .Nothing
  | .clear => .NoToken
  | .redeem => .Token

private def standsOf : ExplicitSession.TokenDecision → Stands
  | .keep => .Admitted
  | .replace => .Asked
  | .refuse => .Refused

theorem link_of_spec (named : Option Bool) :
    of_spec named = asksOf (ExplicitSession.tokenRequest named) := by
  rcases named with _ | ⟨_ | _⟩ <;> simp [of_spec, asksOf, ExplicitSession.tokenRequest]

theorem link_at_admission_spec (request : ExplicitSession.TokenRequest) (captured : Bool) :
    at_admission_spec (asksOf request) captured = standsOf (ExplicitSession.tokenBefore request captured) := by
  cases request <;> cases captured <;> simp [at_admission_spec, asksOf, standsOf, ExplicitSession.tokenBefore]

theorem link_once_admitted_spec (request : ExplicitSession.TokenRequest) (held : Bool) :
    once_admitted_spec (asksOf request) held = standsOf (ExplicitSession.tokenAfter request held) := by
  cases request <;> cases held <;> simp [once_admitted_spec, asksOf, standsOf, ExplicitSession.tokenAfter]

theorem link_clears_token_spec (named : Option Bool) (held : Bool) :
    clears_token_spec named held = ExplicitSession.clearAtExecution named held := by
  rcases named with _ | ⟨_ | _⟩ <;> cases held <;>
    simp [clears_token_spec, ExplicitSession.clearAtExecution, ExplicitSession.tokenAfter, ExplicitSession.tokenRequest]

#print axioms link_of_spec
#print axioms link_at_admission_spec
#print axioms link_once_admitted_spec
#print axioms link_clears_token_spec

end RTDB.Link.token_of_statement
