import RTDB.Core.Temporal.OrderedRead

namespace RTDB.Core.Temporal

variable {Key Value : Type} [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]

omit [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] in
private theorem notEarlierSelf (event : Event Key Value) : event.earlier event = false := by
  simp [Event.earlier]

omit [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] in
private theorem notEarlierBack {older newer : Event Key Value}
    (ordered : older.earlier newer = true) : newer.earlier older = false := by
  have forward : older.time < newer.time ∨ older.time = newer.time ∧ older.ordinal < newer.ordinal := by
    simpa [Event.earlier] using ordered
  cases back : newer.earlier older
  · rfl
  · have reverse : newer.time < older.time ∨ newer.time = older.time ∧ newer.ordinal < older.ordinal := by
      simpa [Event.earlier] using back
    rcases forward with time | ⟨time, ordinal⟩ <;>
      rcases reverse with wrong | ⟨wrong, backOrdinal⟩ <;> omega

private theorem orderedDoesNotErase {prior next : Event Key Value}
    (ordered : orderedAfter next prior = true) : erases next prior = false := by
  by_cases same : next.iid = prior.iid
  · have sameOrder : compare prior.iid next.iid = .eq := Std.LawfulEqOrd.compare_eq_iff_eq.mpr same.symm
    have aging : next.earlier prior = true := by simpa [orderedAfter, sameOrder] using ordered
    simp [erases, notEarlierBack aging]
  · simp [erases, same]

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem liveAppend (previous : List (Event Key Value)) (event : Event Key Value)
    (basis : Basis) (preserves : ∀ prior ∈ previous, erases event prior = false) :
    liveAdmitted (previous ++ [event]) basis = liveAdmitted previous basis ++
      (if atAdmission basis event && liveIn (previous.filter (atAdmission basis)) basis event then [event] else []) := by
  cases atCut : atAdmission basis event
  · simp [liveAdmitted, atCut]
  · let retained := previous.filter (atAdmission basis)
    have same : retained.filter (liveIn (retained ++ [event]) basis) =
        retained.filter (liveIn retained basis) := by
      apply List.filter_congr
      intro prior member
      have inHistory : prior ∈ previous := (List.mem_filter.mp member).1
      simp [liveIn, preserves prior inHistory]
    have noSelf : erases event event = false := by simp [erases, notEarlierSelf]
    have current : liveIn (retained ++ [event]) basis event = liveIn retained basis event := by
      simp [liveIn, noSelf]
    simp [liveAdmitted, atCut, show previous.filter (atAdmission basis) = retained from rfl, same, List.filter_cons, current]

omit [DecidableEq Key] [Std.LawfulEqOrd Key] in
private theorem scanOrderSorts {prior next : Event Key Value}
    (ordered : orderedAfter next prior = true) : newestFirst prior next = true := by
  cases compareKeys : compare prior.iid next.iid with
  | lt => simp [newestFirst, compareKeys]
  | gt => simp [orderedAfter, compareKeys] at ordered
  | eq =>
    have aging : next.earlier prior = true := by simpa [orderedAfter, compareKeys] using ordered
    simp [newestFirst, compareKeys, notEarlierBack aging]

omit [Std.LawfulEqOrd Key] in
theorem liveOrder {events : List (Event Key Value)} (basis : Basis)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    (liveAdmitted events basis).mergeSort newestFirst = liveAdmitted events basis := by
  apply List.mergeSort_of_pairwise
  unfold liveAdmitted
  exact ((ordered.imp scanOrderSorts).filter _).filter _

private def newerFor (event : Event Key Value) (later : Event Key Value) : Bool :=
  later.iid == event.iid && event.earlier later

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem allLiveBelong {history : List (Event Key Value)} {event : Event Key Value}
    (member : event ∈ liveAdmitted history basis) : event ∈ history :=
  (List.mem_filter.mp (List.mem_filter.mp member).1).1

private theorem nothingInPriorIsEarlier {prior next : Event Key Value}
    (ordered : orderedAfter next prior = true) : newerFor prior next = false := by
  by_cases same : next.iid = prior.iid
  · have sameOrder : compare prior.iid next.iid = .eq := Std.LawfulEqOrd.compare_eq_iff_eq.mpr same.symm
    have aging : next.earlier prior = true := by simpa [orderedAfter, sameOrder] using ordered
    simp [newerFor, notEarlierBack aging]
  · simp [newerFor, same]

private theorem allPriorAtIidAreNewer {prior next : Event Key Value}
    (ordered : orderedAfter next prior = true) : newerFor next prior = (prior.iid == next.iid) := by
  by_cases same : prior.iid = next.iid
  · have sameOrder : compare prior.iid next.iid = .eq := Std.LawfulEqOrd.compare_eq_iff_eq.mpr same
    have aging : next.earlier prior = true := by simpa [orderedAfter, sameOrder] using ordered
    simp [newerFor, aging]
  · simp [newerFor, same]

private def selectedAfter [DecidableEq Key] (basis : Basis) (prefixEvents : List (Event Key Value))
    (event : Event Key Value) : Bool :=
  atAdmission basis event && liveIn (prefixEvents.filter (atAdmission basis)) basis event

private theorem rowsAppend (previous : List (Event Key Value)) (event : Event Key Value) (basis : Basis)
    (ordered : (previous ++ [event]).Pairwise (fun prior next => orderedAfter next prior = true)) :
    admittedRows (previous ++ [event]) basis = admittedRows previous basis ++
      (if selectedAfter basis previous event then
        rowsFor event ((liveAdmitted previous basis).filter (·.iid == event.iid)) else []) := by
  have priorOrder := (List.pairwise_append.mp ordered).1
  have cross := (List.pairwise_append.mp ordered).2.2
  have earlier : ∀ prior ∈ previous, orderedAfter event prior = true := by
    intro prior member
    exact cross prior member event (by simp)
  unfold admittedRows
  rw [liveOrder basis ordered, liveOrder basis priorOrder]
  rw [liveAppend previous event basis (fun prior member => orderedDoesNotErase (earlier prior member))]
  let original := liveAdmitted previous basis
  have inputForNew : original.filter (newerFor event) = original.filter (·.iid == event.iid) := by
    apply List.filter_congr
    intro prior member
    exact allPriorAtIidAreNewer (earlier prior (allLiveBelong member))
  have priorNeeds : ∀ prior ∈ original, (original ++ [event]).filter (newerFor prior) =
      original.filter (newerFor prior) := by
    intro prior member
    simp [nothingInPriorIsEarlier (earlier prior (allLiveBelong member))]
  have eventNeeds : (original ++ [event]).filter (newerFor event) = original.filter (newerFor event) := by
    simp [newerFor, notEarlierSelf]
  change ((original ++ if selectedAfter basis previous event then [event] else []).flatMap
      (fun current => rowsFor current ((original ++ if selectedAfter basis previous event then [event] else []).filter
        (newerFor current)))) = original.flatMap (fun current => rowsFor current (original.filter (newerFor current))) ++
      (if selectedAfter basis previous event then rowsFor event (original.filter (·.iid == event.iid)) else [])
  split
  · rw [List.flatMap_append]
    have stable : original.flatMap (fun current => rowsFor current ((original ++ [event]).filter (newerFor current))) =
        original.flatMap (fun current => rowsFor current (original.filter (newerFor current))) := by
      have perMember (items : List (Event Key Value))
          (included : ∀ prior ∈ items, prior ∈ original) :
          items.flatMap (fun current => rowsFor current ((original ++ [event]).filter (newerFor current))) =
          items.flatMap (fun current => rowsFor current (original.filter (newerFor current))) := by
        induction items with
        | nil => rfl
        | cons prior rest ih =>
          simp only [List.flatMap_cons, priorNeeds prior (included prior (by simp))]
          rw [ih (fun candidate member => included candidate (by simp [member]))]
      exact perMember original (fun _ found => found)
    have current : (original ++ [event]).filter (newerFor event) = original.filter (·.iid == event.iid) :=
      eventNeeds.trans inputForNew
    rw [stable, List.flatMap_singleton, current]
  · simp only [List.append_nil]

private def Ahead (earlier : List (Event Key Value)) (event : Event Key Value) : Prop :=
  ∀ prior ∈ earlier, orderedAfter event prior = true

private def activeCursor (previous : Option (Cursor Key Value)) (incoming : Event Key Value) :=
  previous.filter (·.last.iid == incoming.iid)

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem activeSomeSame {cursor : Cursor Key Value} {incoming : Event Key Value}
    (same : cursor.last.iid = incoming.iid) : activeCursor (some cursor) incoming = some cursor := by
  simp [activeCursor, Option.filter_some, same]

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem activeSomeOther {cursor : Cursor Key Value} {incoming : Event Key Value}
    (different : cursor.last.iid ≠ incoming.iid) : activeCursor (some cursor) incoming = none := by
  simp [activeCursor, Option.filter_some, different]

private structure CursorCorrect (basis : Basis) (earlier : List (Event Key Value))
    (cursor : Option (Cursor Key Value)) : Prop where
  last : cursor.map (·.last) = earlier.getLast?
  erasable : ∀ incoming, Ahead earlier incoming →
    ((activeCursor cursor incoming).elim [] (·.erasures)).any (erases · incoming) =
      (earlier.filter (atAdmission basis)).any (erases · incoming)
  later : ∀ incoming, Ahead earlier incoming →
    (activeCursor cursor incoming).elim [] (·.later) =
      (liveAdmitted earlier basis).filter (·.iid == incoming.iid)

omit [Std.LawfulEqOrd Key] in
private theorem emptyCursor (basis : Basis) : CursorCorrect (Key := Key) (Value := Value) basis [] none :=
  ⟨rfl, fun _ _ => rfl, fun _ _ => rfl⟩

omit [Std.LawfulEqOrd Key] in
private theorem CursorCorrect.admitsOrder {earlier : List (Event Key Value)}
    {previous : Option (Cursor Key Value)} (faithful : CursorCorrect basis earlier previous)
    (ahead : Ahead earlier incoming) : previous.all (fun cursor => orderedAfter incoming cursor.last) = true := by
  cases previous with
  | none => rfl
  | some cursor =>
    have included : cursor.last ∈ earlier := List.mem_of_getLast? faithful.last.symm
    exact ahead cursor.last included

private theorem orderStraddlesIid [Std.OrientedOrd Key]
    {prior middle next : Event Key Value}
    (before : orderedAfter middle prior = true) (after : orderedAfter next middle = true)
    (same : prior.iid = next.iid) : middle.iid = next.iid := by
  by_cases equal : middle.iid = next.iid
  · exact equal
  · have priorBefore : compare prior.iid middle.iid = .lt := by
      cases cmp : compare prior.iid middle.iid with
      | lt => rfl
      | eq => exact False.elim (equal ((Std.LawfulEqOrd.compare_eq_iff_eq.mp cmp).symm.trans same))
      | gt => simp [orderedAfter, cmp] at before
    have afterMiddle : compare middle.iid next.iid = .lt := by
      cases cmp : compare middle.iid next.iid with
      | lt => rfl
      | eq => exact False.elim (equal (Std.LawfulEqOrd.compare_eq_iff_eq.mp cmp))
      | gt => simp [orderedAfter, cmp] at after
    have swapping := Std.OrientedOrd.eq_swap (a := prior.iid) (b := middle.iid)
    rw [priorBefore, same, afterMiddle] at swapping
    contradiction

private theorem noPastAtNewIid [Std.OrientedOrd Key] {earlier : List (Event Key Value)}
    {event next : Event Key Value} (eventAhead : Ahead earlier event)
    (nextAhead : Ahead (earlier ++ [event]) next) (switches : event.iid ≠ next.iid) :
    ∀ prior ∈ earlier ++ [event], prior.iid ≠ next.iid := by
  intro prior included same
  simp only [List.mem_append, List.mem_singleton] at included
  rcases included with past | exactEvent
  · have middleNext := nextAhead event (by simp)
    exact switches (orderStraddlesIid (eventAhead prior past) middleNext same)
  · exact switches (exactEvent ▸ same)

private def eraseActive (basis : Basis) (earlier : List (Event Key Value))
    (event : Event Key Value) : Bool :=
  atAdmission basis event && event.op.isErase && !((earlier.filter (atAdmission basis)).any (erases · event))

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem keepOrIgnoreArrival (basis : Basis) (earlier : List (Event Key Value))
    (event next : Event Key Value) (tracked : List (Event Key Value))
    (priorErases : tracked.any (erases · next) = (earlier.filter (atAdmission basis)).any (erases · next)) :
    (if eraseActive basis earlier event then event :: tracked else tracked).any (erases · next) =
      ((earlier ++ [event]).filter (atAdmission basis)).any (erases · next) := by
  cases inPrefix : atAdmission basis event
  · simp [eraseActive, inPrefix, priorErases]
  · cases kind : event.op.isErase
    · have ordinary : erases event next = false := by
        cases op : event.op <;> simp [op, Operation.isErase] at kind <;>
          simp [erases, op, Operation.erasesAt]
      simp [eraseActive, inPrefix, kind, priorErases, ordinary]
    · cases covered : (earlier.filter (atAdmission basis)).any (erases · event)
      · simp [eraseActive, inPrefix, kind, covered, priorErases, Bool.or_comm]
      · have retained_cover (hasEffect : erases event next = true) :
            (earlier.filter (atAdmission basis)).any (erases · next) = true := by
          obtain ⟨prior, member, earlierEffect⟩ := List.any_eq_true.mp covered
          exact List.any_eq_true.mpr ⟨prior, member, erases_trans earlierEffect hasEffect⟩
        cases ever : erases event next
        · simp [eraseActive, inPrefix, kind, covered, priorErases, ever]
        · simp [eraseActive, inPrefix, kind, covered, priorErases, ever, retained_cover ever]

private theorem afterCursorCorrect [Std.OrientedOrd Key]
    (basis : Basis) (earlier : List (Event Key Value)) (event : Event Key Value)
    (previous : Option (Cursor Key Value)) (faithful : CursorCorrect basis earlier previous)
    (ahead : Ahead earlier event) :
    let entity := activeCursor previous event
    let erasures := entity.elim [] (·.erasures)
    let old := entity.elim [] (·.later)
    let keptErase := if eraseActive basis earlier event then event :: erasures else erasures
    let keptWrite := if selectedAfter basis earlier event then old ++ [event] else old
    CursorCorrect basis (earlier ++ [event]) (some ⟨event, keptErase, keptWrite⟩) := by
  dsimp only
  refine ⟨by simp, ?_, ?_⟩
  · intro next nextAhead
    have ordinaryAhead : Ahead earlier next := fun prior member => nextAhead prior (by simp [member])
    by_cases same : event.iid = next.iid
    · have sameScope : activeCursor previous event = activeCursor previous next := by
        simp [activeCursor, same]
      have masked := faithful.erasable next ordinaryAhead
      rw [← sameScope] at masked
      rw [activeSomeSame same, Option.elim_some]
      exact keepOrIgnoreArrival basis earlier event next _ masked
    · have allAway := noPastAtNewIid ahead nextAhead same
      have noErases : ((earlier ++ [event]).filter (atAdmission basis)).any (erases · next) = false := by
        apply List.any_eq_false.mpr
        intro candidate found
        simp [erases, allAway candidate (List.mem_filter.mp found).1]
      rw [activeSomeOther same, noErases]
      rfl
  · intro next nextAhead
    by_cases same : event.iid = next.iid
    · have previously := faithful.later event ahead
      rw [activeSomeSame same, Option.elim_some,
        liveAppend earlier event basis (fun prior member => orderedDoesNotErase (ahead prior member))]
      change (if selectedAfter basis earlier event then ((activeCursor previous event).elim [] (·.later)) ++ [event]
        else (activeCursor previous event).elim [] (·.later)) =
        ((liveAdmitted earlier basis) ++ if selectedAfter basis earlier event then [event] else []).filter
          (·.iid == next.iid)
      rw [previously]
      cases selectedAfter basis earlier event <;> simp [same]
    · have allAway := noPastAtNewIid ahead nextAhead same
      have noRows : (liveAdmitted (earlier ++ [event]) basis).filter (·.iid == next.iid) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro candidate found
        simp [allAway candidate (allLiveBelong found)]
      rw [activeSomeOther same, noRows]
      rfl

private theorem presentStep [Std.OrientedOrd Key]
    (basis : Basis) (earlier : List (Event Key Value)) (event : Event Key Value)
    (previous : Option (Cursor Key Value))
    (faithful : CursorCorrect basis earlier previous) (ahead : Ahead earlier event) :
    ∃ next, CursorCorrect basis (earlier ++ [event]) (some next) ∧
      step basis previous event = .ok (next, if selectedAfter basis earlier event then
        rowsFor event ((liveAdmitted earlier basis).filter (·.iid == event.iid)) else []) := by
  let erasures := (activeCursor previous event).elim [] (·.erasures)
  let later := (activeCursor previous event).elim [] (·.later)
  let status := admitEvent basis event.time event.op.isErase (erasures.any (erases · event))
  let next := Cursor.mk event
    (if eraseActive basis earlier event then event :: erasures else erasures)
    (if selectedAfter basis earlier event then later ++ [event] else later)
  refine ⟨next, afterCursorCorrect basis earlier event previous faithful ahead, ?_⟩
  have exactMask : erasures.any (erases · event) = (earlier.filter (atAdmission basis)).any (erases · event) :=
    faithful.erasable event ahead
  have exactLater : later = (liveAdmitted earlier basis).filter (·.iid == event.iid) := faithful.later event ahead
  have applies : status = .apply ↔ atAdmission basis event = true ∧ erasures.any (erases · event) = false ∧
      (event.op.isErase = true ∨ event.time < basis.cap) := by
    change EventAdmission.admitEvent basis event.time event.op.isErase (erasures.any (erases · event)) = .apply ↔ _
    rw [EventAdmission.admit_applies]
    cases kind : event.op.isErase <;> simp [atAdmission, inCut, kind, and_assoc, and_left_comm, and_comm]
  have updatesErase : eraseActive basis earlier event = true ↔ status = .apply ∧ event.op.isErase = true := by
    rw [applies]
    cases erase : event.op.isErase <;>
      simp [eraseActive, atAdmission, erase, ← exactMask, and_assoc, and_comm]
  have updatesWrite : selectedAfter basis earlier event = true ↔ status = .apply ∧ event.op.isErase = false := by
    rw [applies]
    cases erase : event.op.isErase <;>
      simp [selectedAfter, liveIn, gated, atAdmission, erase, ← exactMask, and_assoc, and_comm]
  have result : step basis previous event = dispatch event erasures later status := by
    simp [step, faithful.admitsOrder ahead, activeCursor, status, erasures, later]
  rw [result]
  cases outcome : status with
  | skip =>
    have erased : eraseActive basis earlier event = false := by simpa [outcome] using updatesErase
    have written : selectedAfter basis earlier event = false := by simpa [outcome] using updatesWrite
    simp [dispatch, next, erased, written]
  | apply =>
    cases kind : event.op.isErase with
    | false =>
      have erased : eraseActive basis earlier event = false := by simpa [outcome, kind] using updatesErase
      have written : selectedAfter basis earlier event = true := by simpa [outcome, kind] using updatesWrite
      simp [dispatch, next, erased, written, kind, exactLater]
    | true =>
      have erased : eraseActive basis earlier event = true := by simpa [outcome, kind] using updatesErase
      have written : selectedAfter basis earlier event = false := by simpa [outcome, kind] using updatesWrite
      simp [dispatch, next, erased, written, kind]

private theorem foldFrom_rows [Std.OrientedOrd Key]
    (basis : Basis)
    (upcoming : List (Event Key Value)) (earlier : List (Event Key Value))
    (cursor : Option (Cursor Key Value)) (faithful : CursorCorrect basis earlier cursor)
    (ordered : (earlier ++ upcoming).Pairwise (fun prior next => orderedAfter next prior = true)) :
    ∃ emitted, foldFrom basis cursor upcoming = .ok emitted ∧
      admittedRows (earlier ++ upcoming) basis = admittedRows earlier basis ++ emitted := by
  induction upcoming generalizing earlier cursor with
  | nil => exact ⟨[], rfl, by simp⟩
  | cons event rest ih =>
    have order := List.pairwise_append.mp ordered
    have afterEarlier : Ahead earlier event := fun prior member => order.2.2 prior member event (by simp)
    have previousAndEvent : (earlier ++ [event]).Pairwise (fun prior next => orderedAfter next prior = true) := by
      apply List.pairwise_append.mpr
      refine ⟨order.1, by simp, ?_⟩
      intro prior member next singleton
      have equal : next = event := List.mem_singleton.mp singleton
      subst next
      exact afterEarlier prior member
    obtain ⟨next, consistent, advanced⟩ :=
      presentStep basis earlier event cursor faithful afterEarlier
    let processed := earlier ++ [event]
    have extendsOrder : (processed ++ rest).Pairwise (fun prior next => orderedAfter next prior = true) := by
      simpa [processed, List.append_assoc] using ordered
    obtain ⟨later, folded, agrees⟩ := ih processed (some next) consistent extendsOrder
    let current := if selectedAfter basis earlier event then
      rowsFor event ((liveAdmitted earlier basis).filter (·.iid == event.iid)) else []
    refine ⟨current ++ later, ?_, ?_⟩
    · simp [foldFrom, advanced, folded, current]
    · have prefixRows : admittedRows processed basis = admittedRows earlier basis ++ current :=
        rowsAppend earlier event basis previousAndEvent
      have sameInput : earlier ++ event :: rest = processed ++ rest := by simp [processed, List.append_assoc]
      rw [sameInput, agrees, prefixRows, List.append_assoc]

theorem fold_eq_rows [Std.OrientedOrd Key] {events : List (Event Key Value)}
    (basis : Basis) (queryWindow : Window)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    fold events basis queryWindow = .ok (capturedAnswer events basis queryWindow) := by
  obtain ⟨emitted, done, agrees⟩ := foldFrom_rows basis events [] none
    (emptyCursor basis) (by simpa using ordered)
  have exactRows : admittedRows events basis = emitted := by simpa [admittedRows, liveAdmitted] using agrees
  simp [fold, done, capturedAnswer, exactRows]

inductive ReadFailure where
  | budget
  | cancelled
  | unreadablePage
  | erasedAssertion
  deriving DecidableEq

def completeRead (ready : Except ReadFailure Unit) (resolved : Except Refusal (List (Row Key Value))) :
    Except (ReadFailure ⊕ Refusal) (List (Row Key Value)) :=
  match ready with
  | .error failure => .error (.inl failure)
  | .ok () => resolved.mapError Sum.inr

theorem shell_only_refuses [Std.OrientedOrd Key] {events : List (Event Key Value)}
    (basis : Basis) (queryWindow : Window)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (ready : Except ReadFailure Unit) :
    completeRead ready (fold events basis queryWindow) =
        .ok (capturedAnswer events basis queryWindow) ∨
      ∃ failure, ready = .error failure ∧
        completeRead ready (fold events basis queryWindow) = .error (.inl failure) := by
  cases ready with
  | ok completed =>
    cases completed
    left
    simp only [completeRead, fold_eq_rows basis queryWindow ordered, Except.mapError]
  | error failure => exact Or.inr ⟨failure, rfl, rfl⟩

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem newerFor_sound {e next : Event Key Value} (h : newerFor e next = true) :
    next.iid = e.iid ∧ e.time ≤ next.time := by
  simp only [newerFor, Bool.and_eq_true, beq_iff_eq] at h
  exact ⟨h.1, Event.time_sound h.2⟩

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem selectedAfter_sound {b : Basis} {es : List (Event Key Value)} {e : Event Key Value}
    (h : selectedAfter b es e = true) : e.time ≤ b.seen ∧ e.time ≤ b.cut ∧ e.time < b.cap := by
  obtain ⟨admit, live⟩ := Bool.and_eq_true_iff.mp h
  obtain ⟨ordinary, cap, _⟩ := liveIn_sound live
  have limits : e.time ≤ b.seen ∧ e.time ≤ b.cut := by
    simpa [atAdmission, ordinary, inCut] using admit
  exact ⟨limits.1, limits.2, cap⟩

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem activeCursor_sound {p : Option (Cursor Key Value)} {e : Event Key Value}
    {c : Cursor Key Value} : activeCursor p e = some c ↔ p = some c ∧ c.last.iid = e.iid := by
  cases p <;> simp [activeCursor, Option.filter]
  constructor
  · rintro ⟨eq, rfl⟩
    exact ⟨rfl, eq⟩
  · rintro ⟨rfl, eq⟩
    exact ⟨eq, rfl⟩

omit [Ord Key] [Std.LawfulEqOrd Key] in
private theorem eraseActive_sound {b : Basis} {es : List (Event Key Value)} {e : Event Key Value}
    (h : eraseActive b es e = true) : e.time ≤ b.seen ∧ e.op.valid = none := by
  simp only [eraseActive, atAdmission, Bool.and_eq_true, decide_eq_true_eq] at h
  exact ⟨h.1.1.1, (Operation.valid_sound _).mpr h.1.2⟩

omit [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] in
theorem completeRead_sound {ready : Except ReadFailure Unit}
    {resolved : Except Refusal (List (Row Key Value))} {rs : List (Row Key Value)} :
    completeRead ready resolved = .ok rs ↔ ready = .ok () ∧ resolved = .ok rs := by
  cases ready <;> cases resolved <;> simp [completeRead, Except.mapError]

/-- Successful completion determines order and the full list, including multiplicity.
    A late bad coordinate discards every earlier fragment. -/
theorem completeRead_fold_iff [Std.TransOrd Key] {events : List (Event Key Value)}
    {basis : Basis} {w : Window} {ready : Except ReadFailure Unit} {out : List (Row Key Value)} :
    completeRead ready (fold events basis w) = .ok out ↔
      ready = .ok () ∧ events.Pairwise (fun prior next => orderedAfter next prior = true) ∧
        out = capturedAnswer events basis w := by
  rw [completeRead_sound]
  constructor
  · rintro ⟨done, ok⟩
    by_cases ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)
    · rw [fold_eq_rows basis w ordered] at ok
      cases ok
      exact ⟨done, ordered, rfl⟩
    · rw [fold_unsorted_pairwise ordered] at ok
      contradiction
  · rintro ⟨done, ordered, rfl⟩
    exact ⟨done, fold_eq_rows basis w ordered⟩

end RTDB.Core.Temporal

namespace RTDB.Core.Temporal

variable [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.TransOrd Key]

/-- At every split, the boundary condition is still on original coordinates.
Source priority cannot make a replay of the same assertion a later event. -/
theorem positioned_pages_iff (page rest : List (Positioned Key Value))
    (basis : Basis) (w : Window) (ready : Except ReadFailure Unit) (out : List (Row Key Value)) :
    completeRead ready (fold ((page ++ rest).map Positioned.event) basis w) = .ok out ↔
      ready = .ok () ∧
      (page.Pairwise Positioned.before ∧ rest.Pairwise Positioned.before ∧
        ∀ p ∈ page, ∀ q ∈ rest, p.before q) ∧
      out = capturedAnswer ((page ++ rest).map Positioned.event) basis w := by
  rw [completeRead_fold_iff, positioned_stream_order, List.pairwise_append]

/-- Once a logical event reaches the basis fold, a changed operation at the
same coordinate cannot complete an interrupted page either. -/
theorem native_retry_refused (page rest : List (Event Key Value))
    (a b : NativeOrdinal) (x y : Key) (s t lo hi : Int) (op next : Operation Value)
    (first : a.event x s op ∈ page) (again : b.event y t next ∈ rest)
    (repeated : (x, (a.event x s op).coord, lo) = (y, (b.event y t next).coord, hi))
    (basis : Basis) (w : Window) :
    fold (page ++ rest) basis w = .error .unsorted := by
  obtain ⟨sameKey, sameTime, sameOrder, _⟩ := (replay_piece_iff a b x y s t lo hi op next).mp repeated
  subst y
  subst t
  subst b
  apply fold_unsorted_pairwise
  rw [List.pairwise_append]
  intro ordered
  have impossible := ordered.2.2 _ first _ again
  cases a <;> simp [orderedAfter, NativeOrdinal.event, positionedEvent, Event.earlier,
    Event.time, Event.ordinal] at impossible

theorem positioned_retry_refused (page rest : List (Positioned Key Value))
    (p : Positioned Key Value) (first : p ∈ page) (again : p ∈ rest)
    (basis : Basis) (w : Window) :
    fold ((page ++ rest).map Positioned.event) basis w = .error .unsorted := by
  apply fold_unsorted_pairwise
  rw [positioned_stream_order, List.pairwise_append]
  intro ordered
  have impossible := ordered.2.2 p first p again
  simp [Positioned.before] at impossible

end RTDB.Core.Temporal
