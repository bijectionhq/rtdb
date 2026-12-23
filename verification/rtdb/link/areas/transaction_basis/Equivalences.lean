import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

/-! `session/src/txn/basis.rs` `reads_at`, `confirms`, `stages` and `shapes`, the contracts of `read_at`, `confirm`,
`stage` and `shape` in Verus area `transaction_basis`, are the decisions of Lean `RTDB.Query.ExplicitSession`, which its `step` follows. -/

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

#print axioms link_reads_at
#print axioms link_confirms
#print axioms link_stages
#print axioms link_shapes

end RTDB.Link.transaction_basis
