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

private def dispatch (meets : Key → Bool) (event : Event Key Value)
    (erasures later : List (Event Key Value)) : Admission →
    Except Refusal (Cursor Key Value × List (Row Key Value))
  | .skip => .ok (⟨event, erasures, later⟩, [])
  | .refuse =>
    if meets event.iid then .error .erasedUnderView
    else .ok (⟨event, erasures, later⟩, [])
  | .apply =>
    if event.op.isErase then .ok (⟨event, event :: erasures, later⟩, [])
    else .ok (⟨event, erasures, later ++ [event]⟩, rowsFor event later)

def step [Ord Key] [DecidableEq Key] (basis : Basis) (meets : Key → Bool)
    (previous : Option (Cursor Key Value)) (event : Event Key Value) :
    Except Refusal (Cursor Key Value × List (Row Key Value)) :=
  if !previous.all (fun cursor => orderedAfter event cursor.last) then
    .error .unsorted
  else
    let entity := previous.filter (·.last.iid == event.iid)
    let erasures := entity.elim [] (·.erasures)
    let later := entity.elim [] (·.later)
    dispatch meets event erasures later
      (admit basis event.time event.op.isErase (erasures.any (erases · event)))

theorem unsorted_refused [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Cursor Key Value}
    (outside : orderedAfter event previous.last = false) :
    step basis meets (some previous) event = .error .unsorted := by
  simp [step, outside]

def foldFrom [Ord Key] [DecidableEq Key] (basis : Basis) (meets : Key → Bool) :
    Option (Cursor Key Value) → List (Event Key Value) → Except Refusal (List (Row Key Value))
  | _, [] => .ok []
  | previous, event :: remaining =>
    match step basis meets previous event with
    | .error refusal => .error refusal
    | .ok (cursor, rows) =>
      match foldFrom basis meets (some cursor) remaining with
      | .error refusal => .error refusal
      | .ok later => .ok (rows ++ later)

def fold [Ord Key] [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis)
    (meets : Key → Bool) (window : Window) : Except Refusal (List (Row Key Value)) :=
  match foldFrom basis meets none events with
  | .error refusal => .error refusal
  | .ok rows => .ok (rows.filterMap (project window))

def OrderedFrom [Ord Key] : Option (Event Key Value) → List (Event Key Value) → Prop
  | _, [] => True
  | previous, event :: rest =>
    previous.all (orderedAfter event) = true ∧ OrderedFrom (some event) rest

private theorem dispatch_preserves_last
    {event : Event Key Value} {cursor : Cursor Key Value} {rows : List (Row Key Value)}
    (accepted : dispatch meets event erasures later state = .ok (cursor, rows)) :
    cursor.last = event := by
  cases state <;> cases domain : meets event.iid <;> cases erased : event.op.isErase <;>
    simp [dispatch, domain, erased] at accepted <;> obtain ⟨rfl, _⟩ := accepted <;> rfl

theorem step_preserves_last [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Option (Cursor Key Value)}
    {cursor : Cursor Key Value} {rows : List (Row Key Value)}
    (accepted : step basis meets previous event = .ok (cursor, rows)) : cursor.last = event := by
  unfold step at accepted
  split at accepted
  · contradiction
  · exact dispatch_preserves_last accepted

private theorem dispatch_refuses_erase_iff {event : Event Key Value} :
    dispatch meets event erasures later state = .error .erasedUnderView ↔
      state = .refuse ∧ meets event.iid = true := by
  cases state <;> cases domain : meets event.iid <;> cases erased : event.op.isErase <;>
    simp [dispatch, domain, erased]

private theorem dispatch_never_unsorted {event : Event Key Value} :
    dispatch meets event erasures later state ≠ .error .unsorted := by
  cases state <;> cases domain : meets event.iid <;> cases erased : event.op.isErase <;>
    simp [dispatch, domain, erased]

theorem step_refuses_erase_iff [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Option (Cursor Key Value)}
    (ordered : previous.all (fun cursor => orderedAfter event cursor.last) = true) :
    step basis meets previous event = .error .erasedUnderView ↔
      erasureTouches basis meets event = true := by
  simp [step, ordered, dispatch_refuses_erase_iff, admit_refuses, erasureTouches, and_assoc]

theorem foldFrom_refuses_erase_iff [Ord Key] [DecidableEq Key]
    {events : List (Event Key Value)} {previous : Option (Cursor Key Value)}
    (ordered : OrderedFrom (previous.map (·.last)) events) :
    foldFrom basis meets previous events = .error .erasedUnderView ↔
      events.any (erasureTouches basis meets) = true := by
  induction events generalizing previous with
  | nil => simp [foldFrom]
  | cons event rest ih =>
    obtain ⟨stepOrdered, restOrdered⟩ := ordered
    have stepOrdered' : previous.all (fun cursor => orderedAfter event cursor.last) = true := by
      simpa [Option.all_map] using stepOrdered
    have touch := step_refuses_erase_iff (basis := basis) (meets := meets) stepOrdered'
    cases stepResult : step basis meets previous event with
    | error refusal =>
      cases refusal with
      | erasedUnderView => simp [foldFrom, stepResult, touch.mp stepResult]
      | unsorted => simp [step, stepOrdered', dispatch_never_unsorted] at stepResult
    | ok result =>
      obtain ⟨cursor, rows⟩ := result
      have last := step_preserves_last stepResult
      have untouched : erasureTouches basis meets event = false := by
        cases touched : erasureTouches basis meets event
        · rfl
        · have refused := touch.mpr touched
          rw [stepResult] at refused
          contradiction
      have smaller := ih (previous := some cursor) (by simpa [last] using restOrdered)
      simp only [List.any_cons, untouched, Bool.false_or, ← smaller, foldFrom, stepResult]
      cases foldFrom basis meets (some cursor) rest <;> simp

theorem orderedFrom_of_pairwise [Ord Key] {events : List (Event Key Value)}
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    OrderedFrom none events := by
  have loop (prior : Option (Event Key Value)) (tail : List (Event Key Value))
      (following : ∀ event ∈ tail, prior.all (orderedAfter event) = true)
      (pairwise : tail.Pairwise (fun prior next => orderedAfter next prior = true)) :
      OrderedFrom prior tail := by
    induction tail generalizing prior with
    | nil => trivial
    | cons event rest ih =>
      have orderedRest := List.pairwise_cons.mp pairwise
      exact ⟨following event (by simp), ih (some event) orderedRest.1 orderedRest.2⟩
  exact loop none events (by simp) ordered

theorem foldFrom_ne_unsorted [Ord Key] [DecidableEq Key]
    {events : List (Event Key Value)} {previous : Option (Cursor Key Value)}
    (ordered : OrderedFrom (previous.map (·.last)) events) :
    foldFrom basis meets previous events ≠ .error .unsorted := by
  induction events generalizing previous with
  | nil => simp [foldFrom]
  | cons event rest ih =>
    obtain ⟨stepOrdered, restOrdered⟩ := ordered
    have stepOrdered' : previous.all (fun cursor => orderedAfter event cursor.last) = true := by
      simpa [Option.all_map] using stepOrdered
    cases stepResult : step basis meets previous event with
    | error refusal =>
      cases refusal with
      | erasedUnderView => simp [foldFrom, stepResult]
      | unsorted => simp [step, stepOrdered', dispatch_never_unsorted] at stepResult
    | ok result =>
      obtain ⟨cursor, rows⟩ := result
      have last := step_preserves_last stepResult
      have smaller := ih (previous := some cursor) (by simpa [last] using restOrdered)
      cases outcome : foldFrom basis meets (some cursor) rest with
      | ok later => simp [foldFrom, stepResult, outcome]
      | error refusal =>
        cases refusal with
        | erasedUnderView => simp [foldFrom, stepResult, outcome]
        | unsorted => exact False.elim (smaller outcome)

theorem fold_refuses_erase_iff [Ord Key] [DecidableEq Key]
    {events : List (Event Key Value)} {queryWindow : Window}
    (ordered : OrderedFrom none events) :
    fold events basis meets queryWindow = .error .erasedUnderView ↔ Erased events basis meets := by
  have internal := foldFrom_refuses_erase_iff (basis := basis) (meets := meets)
    (previous := none) (by exact ordered)
  rw [erased_iff, ← internal]
  unfold fold
  cases foldFrom basis meets none events <;> simp

theorem fold_agrees_on_erasure [Ord Key] [DecidableEq Key]
    {events : List (Event Key Value)} {queryWindow : Window}
    (ordered : OrderedFrom none events) :
    fold events basis meets queryWindow = .error .erasedUnderView ↔
      answer events basis meets queryWindow = .error .erasedUnderView := by
  rw [fold_refuses_erase_iff ordered, erased_iff]
  simp [answer]

end RTDB.Core.Temporal
