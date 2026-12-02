import RTDB.Core.Temporal.Refusal

namespace RTDB.Core.Temporal

inductive Admission where
  | skip
  | apply
  | refuse
  deriving DecidableEq, Repr

def admit (basis : Basis) (time : Int) (erase alreadyErased : Bool) : Admission :=
  if time > basis.seen then .skip
  else if time > basis.cut && erase then .refuse
  else if time > basis.cut || alreadyErased || (!erase && time ≥ basis.cap) then .skip
  else .apply

def admissionRefuses (time : Int) (erase : Bool) (cut seen cap : Int)
    (alreadyErased : Bool) : Prop :=
  admit ⟨cut, seen, cap⟩ time erase alreadyErased = .refuse

theorem admit_refuses :
    admit basis time erase alreadyErased = .refuse ↔
      erase = true ∧ basis.cut < time ∧ time ≤ basis.seen := by
  cases erase <;> cases alreadyErased <;>
    by_cases beyond : basis.seen < time <;> by_cases future : basis.cut < time <;>
    by_cases cap : basis.cap ≤ time <;> simp [admit, beyond, future, cap] <;> omega

theorem admit_applies :
    admit basis time erase alreadyErased = .apply ↔
      time ≤ basis.seen ∧ time ≤ basis.cut ∧ alreadyErased = false ∧
        (erase = true ∨ time < basis.cap) := by
  cases erase <;> cases alreadyErased <;>
    by_cases beyond : basis.seen < time <;> by_cases future : basis.cut < time <;>
    by_cases cap : basis.cap ≤ time <;> simp [admit, beyond, future, cap] <;> omega

structure Cursor (Key Value : Type) where
  last : Event Key Value
  erasures : List (Event Key Value)
  later : List (Event Key Value)

def orderedAfter [Ord Key] (event previous : Event Key Value) : Bool :=
  match compare previous.iid event.iid with
  | .lt => true
  | .gt => false
  | .eq => event.earlier previous

def step [Ord Key] [DecidableEq Key] (basis : Basis) (meets : Key → Bool)
    (previous : Option (Cursor Key Value)) (event : Event Key Value) :
    Except Refusal (Cursor Key Value × List (Row Key Value)) :=
  if !previous.all (fun cursor => orderedAfter event cursor.last) then
    .error .unsorted
  else
    let entity := previous.filter (·.last.iid == event.iid)
    let erasures := entity.elim [] (·.erasures)
    let erased := erasures.any (erases · event)
    let later := entity.elim [] (·.later)
    match admit basis event.time event.op.isErase erased with
    | .skip => .ok (⟨event, erasures, later⟩, [])
    | .refuse =>
      if meets event.iid then .error .erasedUnderView
      else .ok (⟨event, erasures, later⟩, [])
    | .apply =>
      if event.op.isErase then .ok (⟨event, event :: erasures, later⟩, [])
      else .ok (⟨event, erasures, later ++ [event]⟩, rowsFor event later)

theorem unsorted_refused [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Cursor Key Value}
    (outside : orderedAfter event previous.last = false) :
    step basis meets (some previous) event = .error .unsorted := by
  simp [step, outside]

def foldFrom [Ord Key] [DecidableEq Key] (basis : Basis) (meets : Key → Bool) :
    Option (Cursor Key Value) → List (Event Key Value) → Except Refusal (List (Row Key Value))
  | _, [] => .ok []
  | previous, event :: remaining => do
    let (cursor, rows) ← step basis meets previous event
    return rows ++ (← foldFrom basis meets (some cursor) remaining)

def fold [Ord Key] [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis)
    (meets : Key → Bool) (window : Window) : Except Refusal (List (Row Key Value)) := do
  return (← foldFrom basis meets none events).filterMap (project window)

end RTDB.Core.Temporal
