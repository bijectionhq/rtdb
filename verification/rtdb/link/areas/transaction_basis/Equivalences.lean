import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

/-! `session/src/txn/basis.rs` `reads_at`, `confirms` and `stages`, the contracts of `read_at`, `confirm` and `stage` in
Verus area `transaction_basis`, are the decisions of Lean `RTDB.Query.ExplicitSession`, which its `step` follows. -/

namespace RTDB.Link.transaction_basis

open RTDB.Query

def standsOf : ExplicitSession.Stands → Stands
  | .idle => .Idle
  | .undeclared => .Undeclared
  | .declared => .Declared
  | .pinned => .Pinned
  | .unopened => .Unopened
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

#print axioms link_reads_at
#print axioms link_confirms
#print axioms link_stages

end RTDB.Link.transaction_basis
