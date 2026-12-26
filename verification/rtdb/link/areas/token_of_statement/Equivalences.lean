import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

namespace RTDB.Link.token_of_statement

open RTDB.Query

theorem link_same_database_spec (observed expected : Vector UInt8 16) :
    same_database_spec observed expected ↔ ExplicitSession.snapshotDatabase observed expected := by
  simp [same_database_spec, ExplicitSession.snapshotDatabase]

theorem link_is_named_spec (admitted : Option (Vector UInt8 16 × Nat × Vector UInt8 32))
    (database : Vector UInt8 16) (position : Nat) (history : Vector UInt8 32) :
    is_named_spec admitted database position history ↔
      ExplicitSession.snapshotMatches admitted database position history := by
  rcases admitted with _ | ⟨held, atPosition, holder⟩ <;>
    simp [is_named_spec, ExplicitSession.snapshotMatches, ExplicitSession.snapshotDatabase]

theorem link_restored_token_rejected_spec (restored matchesRead : Bool) :
    restored_token_rejected_spec restored matchesRead ↔ ExplicitSession.rejectsSnapshot restored matchesRead := by
  cases restored <;> cases matchesRead <;> simp [restored_token_rejected_spec, ExplicitSession.rejectsSnapshot]

theorem link_caller_issues_snapshot_token_spec (session unrestricted captured keys : Bool) :
    caller_issues_snapshot_token_spec session unrestricted captured keys ↔
      ExplicitSession.issuesSnapshot session unrestricted captured keys := by
  cases session <;> cases unrestricted <;> cases captured <;> cases keys <;>
    simp [caller_issues_snapshot_token_spec, ExplicitSession.issuesSnapshot]

#print axioms link_same_database_spec
#print axioms link_is_named_spec
#print axioms link_restored_token_rejected_spec
#print axioms link_caller_issues_snapshot_token_spec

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
