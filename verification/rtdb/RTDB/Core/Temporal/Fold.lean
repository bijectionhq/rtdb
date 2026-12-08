import RTDB.Core.Temporal.Refusal
import RTDB.Core.Temporal.EventAdmission

namespace RTDB.Core.Temporal

abbrev Admission := EventAdmission.Admission
abbrev admitEvent := EventAdmission.admitEvent

structure Cursor (Key Value : Type) where
  last : Event Key Value
  erasures : List (Event Key Value)
  later : List (Event Key Value)

def orderedAfter [Ord Key] (event previous : Event Key Value) : Bool :=
  match compare previous.iid event.iid with
  | .lt => true
  | .gt => false
  | .eq => event.earlier previous

def dispatch (_meets : Key → Bool) (event : Event Key Value)
    (erasures later : List (Event Key Value)) : Admission →
    Except Refusal (Cursor Key Value × List (Row Key Value))
  | .skip => .ok (⟨event, erasures, later⟩, [])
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
      (admitEvent basis event.time event.op.isErase (erasures.any (erases · event)))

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
  cases state <;> cases erased : event.op.isErase <;>
    simp [dispatch, erased] at accepted <;> obtain ⟨rfl, _⟩ := accepted <;> rfl

theorem step_preserves_last [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Option (Cursor Key Value)}
    {cursor : Cursor Key Value} {rows : List (Row Key Value)}
    (accepted : step basis meets previous event = .ok (cursor, rows)) : cursor.last = event := by
  unfold step at accepted
  split at accepted
  · contradiction
  · exact dispatch_preserves_last accepted

private theorem dispatch_ne_error {event : Event Key Value} (refusal : Refusal) :
    dispatch meets event erasures later state ≠ .error refusal := by
  cases state <;> cases erased : event.op.isErase <;> simp [dispatch, erased]

theorem step_ne_erasedSinceBasis [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Option (Cursor Key Value)} :
    step basis meets previous event ≠ .error .erasedSinceBasis := by
  unfold step
  split
  · simp
  · exact dispatch_ne_error _

theorem foldFrom_ne_erasedSinceBasis [Ord Key] [DecidableEq Key]
    {events : List (Event Key Value)} {previous : Option (Cursor Key Value)} :
    foldFrom basis meets previous events ≠ .error .erasedSinceBasis := by
  induction events generalizing previous with
  | nil => simp [foldFrom]
  | cons event rest ih =>
    cases current : step basis meets previous event with
    | error refusal =>
      cases refusal with
      | unsorted => simp [foldFrom, current]
      | erasedSinceBasis => exact False.elim (step_ne_erasedSinceBasis current)
    | ok result =>
      obtain ⟨cursor, rows⟩ := result
      cases remaining : foldFrom basis meets (some cursor) rest with
      | ok later => simp [foldFrom, current, remaining]
      | error refusal =>
        cases refusal with
        | unsorted => simp [foldFrom, current, remaining]
        | erasedSinceBasis => exact False.elim (ih remaining)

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
      | erasedSinceBasis => simp [foldFrom, stepResult]
      | unsorted => simp [step, stepOrdered', dispatch_ne_error] at stepResult
    | ok result =>
      obtain ⟨cursor, rows⟩ := result
      have last := step_preserves_last stepResult
      have smaller := ih (previous := some cursor) (by simpa [last] using restOrdered)
      cases outcome : foldFrom basis meets (some cursor) rest with
      | ok later => simp [foldFrom, stepResult, outcome]
      | error refusal =>
        cases refusal with
        | erasedSinceBasis => simp [foldFrom, stepResult, outcome]
        | unsorted => exact False.elim (smaller outcome)

end RTDB.Core.Temporal
