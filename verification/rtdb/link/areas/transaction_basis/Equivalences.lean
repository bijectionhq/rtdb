import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

/-! The contracts in `session/src/txn/basis.rs` describe the read, staged write and commit decisions of
`RTDB.Query.ExplicitSession`, including which basis a retry may change. -/

namespace RTDB.Link.transaction_basis

open RTDB.Query

def standsOf : ExplicitSession.Stands → Stands
  | .idle => .Idle
  | .undeclared => .Undeclared
  | .declared => .Declared
  | .pinned => .Pinned
  | .unopened keyed => .Unopened keyed
  | .staged confirmed => .Staged confirmed
  | .failed => .Failed

def readAtOf : ExplicitSession.ReadAt → ReadAt
  | .refused => .Refused
  | .kept => .Kept
  | .fixed => .Fixed
  | .once => .Once
  | .staged => .Staged

def confirmOf : ExplicitSession.Confirm → Confirm
  | .openFresh => .Open
  | .reopen => .Reopen
  | .goesOn => .Stands

def stageOf : ExplicitSession.Stage → Stage
  | .begins => .Begins
  | .continues => .Continues
  | .readOnly => .ReadOnly

def declaresOf : ExplicitSession.Declares → Declares
  | .zone => .Zone
  | .readOnly => .ReadOnly
  | .readWrite keyed => .ReadWrite keyed

def shapeOf : ExplicitSession.Shape → Shape
  | .outside => .Outside
  | .fixed => .Fixed
  | .lateKey => .LateKey
  | .dropsKey => .DropsKey
  | .takes => .Takes

def foundOf : ExplicitSession.Resolution → Found
  | .writes => .Writes
  | .empty => .Nothing
  | .failed => .Failed
  | .stopped => .Stopped

def judgmentOf : ExplicitSession.Judgment → JudgedAt
  | .kept => .Kept
  | .fresh => .Fresh

theorem link_reads_at (stands : ExplicitSession.Stands) (autoCommit : Bool) :
    reads_at (standsOf stands) autoCommit = readAtOf (ExplicitSession.readsAt stands autoCommit) := by
  cases stands <;> cases autoCommit <;> simp [reads_at, standsOf, readAtOf, ExplicitSession.readsAt]

theorem link_confirms (stands : ExplicitSession.Stands) :
    confirms (standsOf stands) = confirmOf (ExplicitSession.confirms stands) := by
  rcases stands with _ | _ | _ | _ | _ | ⟨_ | _⟩ | _ <;>
    simp [confirms, standsOf, confirmOf, ExplicitSession.confirms]

theorem link_stages (stands : ExplicitSession.Stands) :
    stages (standsOf stands) = stageOf (ExplicitSession.stages stands) := by
  cases stands <;> simp [stages, standsOf, stageOf, ExplicitSession.stages]

theorem link_shapes (stands : ExplicitSession.Stands) (autoCommit : Bool) (to : ExplicitSession.Declares) :
    shapes (standsOf stands) autoCommit (declaresOf to) =
      shapeOf (ExplicitSession.shapes stands autoCommit to) := by
  rcases stands with _ | _ | _ | _ | ⟨_ | _⟩ | _ | _ <;> cases autoCommit <;> rcases to with _ | _ | ⟨_ | _⟩ <;>
    simp [shapes, standsOf, declaresOf, shapeOf, ExplicitSession.shapes, ExplicitSession.fixes, ExplicitSession.revises]

theorem link_confirmed_first (returning draws : Bool) :
    confirmed_first returning draws ↔ ExplicitSession.opensConfirmed returning draws = true := by
  cases returning <;> cases draws <;> simp [confirmed_first, ExplicitSession.opensConfirmed]

theorem link_settled_spec (confirmed shown : Bool) :
    settled_spec confirmed shown ↔ ExplicitSession.basisSettled confirmed shown = true := by
  cases confirmed <;> cases shown <;> simp [settled_spec, ExplicitSession.basisSettled]

theorem link_judged (settled : Bool) (result : ExplicitSession.Resolution) :
    judged settled (foundOf result) = judgmentOf (ExplicitSession.judgedAt settled result) := by
  cases settled <;> cases result <;> simp [judged, foundOf, judgmentOf, ExplicitSession.judgedAt]

theorem link_resolves_again_spec (shown : Bool) :
    resolves_again_spec shown ↔ ExplicitSession.mayResolveAgain shown = true := by
  cases shown <;> simp [resolves_again_spec, ExplicitSession.mayResolveAgain]

#print axioms link_reads_at
#print axioms link_confirms
#print axioms link_stages
#print axioms link_shapes
#print axioms link_confirmed_first
#print axioms link_settled_spec
#print axioms link_judged
#print axioms link_resolves_again_spec

end RTDB.Link.transaction_basis
