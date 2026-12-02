import RTDB.Core.Temporal.Basis

namespace RTDB.Core.Temporal

open RTDB.Core (tMax)

inductive Operation (Value : Type) where
  | put (value : Value) (valid : Span)
  | delete (valid : Span)
  | erase
  | eraseBefore (bound : Int)
  deriving DecidableEq, Repr

def Operation.valid : Operation Value → Option Span
  | .put _ valid | .delete valid => some valid
  | .erase | .eraseBefore _ => none

def Operation.isErase : Operation Value → Bool
  | .erase | .eraseBefore _ => true
  | _ => false

def Operation.erasesAt (op : Operation Value) (time : Int) : Bool :=
  match op with
  | .erase => true
  | .eraseBefore bound => time < bound
  | .put .. | .delete _ => false

theorem Operation.erasesAt_downward (op : Operation Value) (earlier : old ≤ recent)
    (erased : op.erasesAt recent = true) : op.erasesAt old = true := by
  cases op <;> simp [Operation.erasesAt] at * <;> omega

structure Event (Key Value : Type) where
  iid : Key
  coord : Coord
  op : Operation Value
  deriving DecidableEq, Repr

def Event.time (event : Event Key Value) : Int := event.coord.t

def Event.ordinal (event : Event Key Value) : Nat := event.coord.ord

def Event.earlier (old new : Event Key Value) : Bool :=
  old.time < new.time || (old.time == new.time && old.ordinal < new.ordinal)

def inCut (basis : Basis) (event : Event Key Value) : Bool :=
  event.time ≤ basis.cut

def gated (basis : Basis) (event : Event Key Value) : Bool :=
  event.op.isErase || event.time < basis.cap

def erases [DecidableEq Key] (eraser event : Event Key Value) : Bool :=
  eraser.iid == event.iid && event.earlier eraser && eraser.op.erasesAt event.time

def liveIn [DecidableEq Key] (throughCut : List (Event Key Value)) (basis : Basis)
    (event : Event Key Value) : Bool :=
  gated basis event && !event.op.isErase && !(throughCut.any (erases · event))

def liveEvents [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Event Key Value) :=
  let throughCut := events.filter (inCut basis)
  throughCut.filter (liveIn throughCut basis)

def newestFirst [Ord Key] (left right : Event Key Value) : Bool :=
  match compare left.iid right.iid with
  | .lt => true
  | .gt => false
  | .eq => !(left.earlier right)

def Event.covers (event : Event Key Value) (t : Int) : Bool :=
  event.op.valid.any fun span => decide (span.mem t)

def winner [DecidableEq Key] [Ord Key] (events : List (Event Key Value))
    (basis : Basis) (iid : Key) (system valid : Int) : Option (Event Key Value) :=
  let candidates := (liveEvents events basis).filter fun event =>
    event.iid == iid && event.time ≤ system && event.covers valid
  (candidates.mergeSort newestFirst).head?

def sysTo (later : List (Event Key Value)) (valid : Int) : Int :=
  later.foldl (fun ceiling event => if event.covers valid then min ceiling event.time else ceiling) tMax

private def cells (valid : Span) (later : List (Event Key Value)) : List Span :=
  let bounds := later.filterMap fun event => event.op.valid.map (·.inter valid)
  let ends := bounds.flatMap fun span => [span.lo, span.hi]
  let ordered := (valid.lo :: valid.hi :: ends.filter (fun t => valid.lo < t && t < valid.hi)).mergeSort
  (ordered.zip ordered.tail).filterMap fun (lo, hi) =>
    if lo < hi then some ⟨lo, hi⟩ else none

private def coalesce : List (Span × Int) → List (Span × Int)
  | [] => []
  | (valid, ceiling) :: rest =>
    match coalesce rest with
    | (next, nextUntil) :: remaining =>
      if ceiling == nextUntil && valid.hi == next.lo then
        (⟨valid.lo, next.hi⟩, ceiling) :: remaining
      else
        (valid, ceiling) :: (next, nextUntil) :: remaining
    | [] => [(valid, ceiling)]

def rowsFor (event : Event Key Value) (later : List (Event Key Value)) :
    List (Row Key Value) :=
  match event.op with
  | .put value valid =>
    let runs := coalesce ((cells valid later).map fun cell => (cell, sysTo later cell.lo))
    runs.filterMap fun (cell, ceiling) =>
      if event.time < ceiling then
        some ⟨event.iid, event.coord, value, cell, ⟨event.time, ceiling⟩⟩
      else
        none
  | .delete _ | .erase | .eraseBefore _ => []

def rows [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Row Key Value) :=
  let live := (liveEvents events basis).mergeSort newestFirst
  live.flatMap fun event =>
    rowsFor event (live.filter fun candidate => candidate.iid == event.iid && event.earlier candidate)

def Erased (events : List (Event Key Value)) (basis : Basis) (meets : Key → Bool) : Prop :=
  ∃ event ∈ events, event.op.isErase = true ∧ basis.cut < event.time ∧
    event.time ≤ basis.seen ∧ meets event.iid = true

def erasureTouches (basis : Basis) (meets : Key → Bool) (event : Event Key Value) : Bool :=
  event.op.isErase && basis.cut < event.time && event.time ≤ basis.seen && meets event.iid

inductive Refusal where
  | erasedUnderView
  | unsorted
  deriving DecidableEq, Repr

def answer [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis)
    (meets : Key → Bool) (window : Window) : Except Refusal (List (Row Key Value)) :=
  if events.any (erasureTouches basis meets) then .error .erasedUnderView
  else .ok ((rows events basis).filterMap (project window))

end RTDB.Core.Temporal
