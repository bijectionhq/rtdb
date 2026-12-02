import RTDB.Core.Temporal.Ref

namespace RTDB.Core.Temporal

def cutTime (history : List (Entry Value)) (cut : Pos) : Option Time :=
  ((batches (history.take cut)).getLast?).map (·.t_c)

def timeBasis (history : List (Entry Value)) (cut seen : Pos) (cap : Time) : Option Basis :=
  let throughCut := (cutTime history cut).getD (tMin - 1)
  let throughSeen := (cutTime history seen).getD (tMin - 1)
  if cut ≤ seen ∧ seen ≤ history.length ∧ throughCut ≤ throughSeen ∧ cap ≤ throughCut + 1 then
    some ⟨throughCut, throughSeen, cap⟩
  else none

theorem timeBasis_sound (history : List (Entry Value)) (cut seen : Pos) (cap : Time)
    (admitted : timeBasis history cut seen cap = some basis) :
    cut ≤ seen ∧ seen ≤ history.length ∧ basis.cut ≤ basis.seen ∧ basis.cap ≤ basis.cut + 1 := by
  dsimp only [timeBasis] at admitted
  split at admitted
  next ordered =>
    cases admitted
    exact ordered
  next => contradiction

inductive ProjectionRefusal where
  | eraseBoundAfterBatch (position bound : Pos)
  deriving DecidableEq, Repr

private def lowerOperation (history : List (Entry Value)) (checkedTable : TableRef)
    (position : Pos) (coordinate : Coord) : Op Value → Except ProjectionRefusal (List (Event Iid Value))
  | .put table iid valid value =>
    .ok (if table == checkedTable then [⟨iid, coordinate, .put value valid⟩] else [])
  | .delete table iid valid =>
    .ok (if table == checkedTable then [⟨iid, coordinate, .delete valid⟩] else [])
  | .erase scope bound =>
    if bound > position then .error (.eraseBoundAfterBatch position bound)
    else if scope.table != checkedTable then .ok []
    else
      let operation := if bound == position then Operation.erase
        else .eraseBefore (((cutTime history (bound - 1)).getD (tMin - 1)) + 1)
      .ok (scope.iids.eraseDups.map (⟨·, coordinate, operation⟩))
  | _ => .ok []

def eventsFor (history : List (Entry Value)) (table : TableRef) :
    Except ProjectionRefusal (List (Event Iid Value)) := do
  let batches ← history.zipIdx.mapM fun (entry, position) => do
    match entry with
    | .batch batch =>
      pure (← batch.ops.zipIdx.mapM fun (op, ordinal) =>
        lowerOperation history table (position + 1) ⟨batch.t_c, ordinal⟩ op).flatten
    | _ => pure []
  return batches.flatten

theorem genesis_has_no_batch_time (history : List (Entry Value)) : cutTime history 0 = none := by
  simp [cutTime, batches]

end RTDB.Core.Temporal
