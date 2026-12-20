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

def dispatch (event : Event Key Value)
    (erasures later : List (Event Key Value)) : Admission →
    Except Refusal (Cursor Key Value × List (Row Key Value))
  | .skip => .ok (⟨event, erasures, later⟩, [])
  | .apply =>
    if event.op.isErase then .ok (⟨event, event :: erasures, later⟩, [])
    else .ok (⟨event, erasures, later ++ [event]⟩, rowsFor event later)

def step [Ord Key] [DecidableEq Key] (basis : Basis)
    (previous : Option (Cursor Key Value)) (event : Event Key Value) :
    Except Refusal (Cursor Key Value × List (Row Key Value)) :=
  if !previous.all (fun cursor => orderedAfter event cursor.last) then
    .error .unsorted
  else
    let entity := previous.filter (·.last.iid == event.iid)
    let erasures := entity.elim [] (·.erasures)
    let later := entity.elim [] (·.later)
    dispatch event erasures later
      (admitEvent basis event.time event.op.isErase (erasures.any (erases · event)))

theorem unsorted_refused [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Cursor Key Value}
    (outside : orderedAfter event previous.last = false) :
    step basis (some previous) event = .error .unsorted := by
  simp [step, outside]

def foldFrom [Ord Key] [DecidableEq Key] (basis : Basis) :
    Option (Cursor Key Value) → List (Event Key Value) → Except Refusal (List (Row Key Value))
  | _, [] => .ok []
  | previous, event :: remaining =>
    match step basis previous event with
    | .error refusal => .error refusal
    | .ok (cursor, rows) =>
      match foldFrom basis (some cursor) remaining with
      | .error refusal => .error refusal
      | .ok later => .ok (rows ++ later)

/-- After an applied full erase the deferred ceiling is unobservable. Keep the
    order cursor even for masked input, so an invalid suffix still refuses. -/
theorem full_erase_forgets_ceiling [Ord Key] [Std.LawfulEqOrd Key] [DecidableEq Key]
    (basis : Basis) (marker : Event Key Value) (full : marker.op = .erase)
    (erasures later remaining : List (Event Key Value)) :
    foldFrom basis (some ⟨marker, marker :: erasures, later⟩) remaining =
      foldFrom basis (some ⟨marker, marker :: erasures, []⟩) remaining := by
  have loop (last : Event Key Value) (tail : List (Event Key Value))
      (same : marker.iid = last.iid) (past : last = marker ∨ last.earlier marker = true) :
      foldFrom basis (some ⟨last, marker :: erasures, later⟩) tail =
        foldFrom basis (some ⟨last, marker :: erasures, []⟩) tail := by
    induction tail generalizing last with
    | nil => rfl
    | cons event rest ih =>
      by_cases stays : last.iid = event.iid
      · cases order : orderedAfter event last with
        | false => simp [foldFrom, order, step]
        | true =>
          have cmp := Std.LawfulEqOrd.compare_eq_iff_eq.mpr stays
          have older : event.earlier last = true := by simpa [orderedAfter, cmp] using order
          have before : event.earlier marker = true := by
            rcases past with equal | prior
            · exact equal ▸ older
            · exact earlier_trans older prior
          have masked : erases marker event = true := by
            simp [erases, same.trans stays, before, full, Operation.erasesAt]
          have skip (history : List (Event Key Value)) :
              step basis (some ⟨last, marker :: erasures, history⟩) event =
                .ok (⟨event, marker :: erasures, history⟩, []) := by
            simp [step, order, Option.filter_some, stays, masked, admitEvent,
              EventAdmission.admitEvent, dispatch]
          simp only [foldFrom, skip, ih event (same.trans stays) (Or.inr before)]
      · simp [foldFrom, step, Option.filter_some, stays]
  exact loop marker remaining rfl (Or.inl rfl)

def fold [Ord Key] [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis)
    (window : Window) : Except Refusal (List (Row Key Value)) :=
  match foldFrom basis none events with
  | .error refusal => .error refusal
  | .ok rows => .ok (rows.filterMap (project window))

def OrderedFrom [Ord Key] : Option (Event Key Value) → List (Event Key Value) → Prop
  | _, [] => True
  | previous, event :: rest =>
    previous.all (orderedAfter event) = true ∧ OrderedFrom (some event) rest

private theorem dispatch_preserves_last
    {event : Event Key Value} {cursor : Cursor Key Value} {rows : List (Row Key Value)}
    (accepted : dispatch event erasures later state = .ok (cursor, rows)) :
    cursor.last = event := by
  cases state <;> cases erased : event.op.isErase <;>
    simp [dispatch, erased] at accepted <;> obtain ⟨rfl, _⟩ := accepted <;> rfl

theorem step_preserves_last [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Option (Cursor Key Value)}
    {cursor : Cursor Key Value} {rows : List (Row Key Value)}
    (accepted : step basis previous event = .ok (cursor, rows)) : cursor.last = event := by
  unfold step at accepted
  split at accepted
  · contradiction
  · exact dispatch_preserves_last accepted

private theorem dispatch_ne_error {event : Event Key Value} (refusal : Refusal) :
    dispatch event erasures later state ≠ .error refusal := by
  cases state <;> cases erased : event.op.isErase <;> simp [dispatch, erased]

theorem step_ne_erasedSinceBasis [Ord Key] [DecidableEq Key]
    {event : Event Key Value} {previous : Option (Cursor Key Value)} :
    step basis previous event ≠ .error .erasedSinceBasis := by
  unfold step
  split
  · simp
  · exact dispatch_ne_error _

theorem foldFrom_ne_erasedSinceBasis [Ord Key] [DecidableEq Key]
    {events : List (Event Key Value)} {previous : Option (Cursor Key Value)} :
    foldFrom basis previous events ≠ .error .erasedSinceBasis := by
  induction events generalizing previous with
  | nil => simp [foldFrom]
  | cons event rest ih =>
    cases current : step basis previous event with
    | error refusal =>
      cases refusal with
      | unsorted => simp [foldFrom, current]
      | erasedSinceBasis => exact False.elim (step_ne_erasedSinceBasis current)
    | ok result =>
      obtain ⟨cursor, rows⟩ := result
      cases remaining : foldFrom basis (some cursor) rest with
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
    foldFrom basis previous events ≠ .error .unsorted := by
  induction events generalizing previous with
  | nil => simp [foldFrom]
  | cons event rest ih =>
    obtain ⟨stepOrdered, restOrdered⟩ := ordered
    have stepOrdered' : previous.all (fun cursor => orderedAfter event cursor.last) = true := by
      simpa [Option.all_map] using stepOrdered
    cases stepResult : step basis previous event with
    | error refusal =>
      cases refusal with
      | erasedSinceBasis => simp [foldFrom, stepResult]
      | unsorted => simp [step, stepOrdered', dispatch_ne_error] at stepResult
    | ok result =>
      obtain ⟨cursor, rows⟩ := result
      have last := step_preserves_last stepResult
      have smaller := ih (previous := some cursor) (by simpa [last] using restOrdered)
      cases outcome : foldFrom basis (some cursor) rest with
      | ok later => simp [foldFrom, stepResult, outcome]
      | error refusal =>
        cases refusal with
        | erasedSinceBasis => simp [foldFrom, stepResult, outcome]
        | unsorted => exact False.elim (smaller outcome)

theorem orderedAfter_sound [Ord Key] {e prior : Event Key Value}
    (same : compare prior.iid e.iid = .eq) (h : orderedAfter e prior = true) :
    e.time < prior.time ∨ e.time = prior.time ∧ e.ordinal < prior.ordinal := by
  apply Event.earlier_sound.mp
  simpa [orderedAfter, same] using h

theorem admitEvent_sound {b : Basis} {t : Int} {erase masked : Bool}
    (accepted : admitEvent b t erase masked = .apply) : masked = false ∧ t ≤ b.seen := by
  obtain ⟨observed, clear, _⟩ := (EventAdmission.admit_applies ..).mp accepted
  exact ⟨clear, observed⟩

theorem dispatch_sound {e : Event Key Value} {prior later : List (Event Key Value)}
    {state : Admission} {c : Cursor Key Value} {rs : List (Row Key Value)}
    (ok : dispatch e prior later state = .ok (c, rs)) (emitted : rs ≠ []) :
    state = .apply ∧ e.op.isErase = false ∧ rs = rowsFor e later ∧ c.later = later ++ [e] := by
  cases state <;> cases erased : e.op.isErase <;> simp [dispatch, erased] at ok <;>
    obtain ⟨rfl, rfl⟩ := ok <;> simp_all

theorem step_sound [Ord Key] [DecidableEq Key] {e : Event Key Value} {prior : Cursor Key Value}
    {c : Cursor Key Value} {rs : List (Row Key Value)}
    (ok : step basis (some prior) e = .ok (c, rs)) :
    orderedAfter e prior.last = true ∧ c.last = e := by
  cases h : orderedAfter e prior.last with
  | false => rw [unsorted_refused h] at ok; contradiction
  | true => exact ⟨rfl, step_preserves_last ok⟩

theorem foldFrom_sound [Ord Key] [DecidableEq Key] {es : List (Event Key Value)}
    {prior : Option (Cursor Key Value)} (b : Basis)
    (ordered : OrderedFrom (prior.map (·.last)) es) :
    ∃ rs, foldFrom b prior es = .ok rs := by
  cases h : foldFrom b prior es with
  | ok rs => exact ⟨rs, rfl⟩
  | error refusal =>
    cases refusal with
    | unsorted => exact False.elim (foldFrom_ne_unsorted ordered h)
    | erasedSinceBasis => exact False.elim (foldFrom_ne_erasedSinceBasis h)

theorem fold_sound [Ord Key] [DecidableEq Key] {es : List (Event Key Value)}
    (b : Basis) (w : Window)
    (ordered : OrderedFrom none es) :
    ∃ rs, fold es b w = .ok rs ∧
      ∀ r ∈ rs, ∃ source : Row Key Value, project w source = some r := by
  obtain ⟨raw, ok⟩ := foldFrom_sound (prior := none) b ordered
  refine ⟨raw.filterMap (project w), by simp [fold, ok], ?_⟩
  intro r included
  obtain ⟨source, _, projected⟩ := List.mem_filterMap.mp included
  exact ⟨source, projected⟩

end RTDB.Core.Temporal
