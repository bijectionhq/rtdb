import RTDB.Core.Temporal.FoldRows
import RTDB.Query.OuterJoin
import RTDB.Repr.Temporal.Rectangles
import RTDB.Repr.Layout.OrderedRead

namespace RTDB.Query.SearchVisibility

open RTDB.Core RTDB.Core.Temporal
open RTDB.Repr.Temporal (meets)

def merge (leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo : Int) : Option (Int × Int × Int × Int) :=
  (RTDB.Repr.Temporal.merge ⟨leftFrom, leftTo⟩ ⟨leftSystemFrom, leftSystemTo⟩
    ⟨rightFrom, rightTo⟩ ⟨rightSystemFrom, rightSystemTo⟩).map fun (valid, system) =>
      (valid.lo, valid.hi, system.lo, system.hi)

def canShadow (systemStart systemEnd eventTime : Int) (erase : Bool) : Prop :=
  RTDB.Repr.Temporal.shadows ⟨systemStart, systemEnd⟩ eventTime erase

theorem erasure_masks_closed_rectangles (systemStart systemEnd eventTime : Int)
    (later : systemStart < eventTime) : canShadow systemStart systemEnd eventTime true := by
  exact (RTDB.Repr.Temporal.erase_shadows_iff ⟨systemStart, systemEnd⟩ eventTime).mpr later

theorem ordinary_event_needs_overlap (systemStart systemEnd eventTime : Int)
    (closed : systemEnd ≤ eventTime) : ¬ canShadow systemStart systemEnd eventTime false := by
  intro shadow
  exact Int.not_lt.mpr closed
    ((RTDB.Repr.Temporal.ordinary_shadows_iff ⟨systemStart, systemEnd⟩ eventTime).mp shadow).2

private theorem meets_iff (window : Window) (row : Row Key Value) :
    meets window row = true ↔ ∃ valid system, row.valid.mem valid ∧ window.valid.mem valid ∧
      row.system.mem system ∧ window.system.mem system := by
  rw [← RTDB.Repr.Temporal.projection_meets]
  exact RTDB.Repr.Temporal.projection_contains_common_point window row

theorem merge_result_preserves_window_visibility (window : Window) (left right : Row Key Value)
    (lo hi systemFrom systemTo : Int)
    (leftOrdered : left.valid.lo ≤ left.valid.hi) (rightOrdered : right.valid.lo ≤ right.valid.hi)
    (result : merge left.valid.lo left.valid.hi left.system.lo left.system.hi
      right.valid.lo right.valid.hi right.system.lo right.system.hi = some (lo, hi, systemFrom, systemTo)) :
    meets window { left with valid := ⟨lo, hi⟩, system := ⟨systemFrom, systemTo⟩ } =
      (meets window left || meets window right) := by
  have shared : RTDB.Repr.Temporal.merge left.valid left.system right.valid right.system =
      some (⟨lo, hi⟩, ⟨systemFrom, systemTo⟩) := by
    change (RTDB.Repr.Temporal.merge left.valid left.system right.valid right.system).map
      (fun (valid, system) => (valid.lo, valid.hi, system.lo, system.hi)) =
        some (lo, hi, systemFrom, systemTo) at result
    cases merged : RTDB.Repr.Temporal.merge left.valid left.system right.valid right.system with
    | none => simp [merged] at result
    | some spans =>
      rcases spans with ⟨⟨validLo, validHi⟩, ⟨systemLo, systemHi⟩⟩
      simp only [merged, Option.map_some, Option.some.injEq, Prod.mk.injEq] at result
      rcases result with ⟨rfl, rfl, rfl, rfl⟩
      rfl
  have preserves (valid system : Int) :=
    RTDB.Repr.Temporal.merge_preserves_points left.valid left.system right.valid right.system
      (⟨lo, hi⟩, ⟨systemFrom, systemTo⟩) valid system leftOrdered rightOrdered shared
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.or_eq_true, meets_iff]
  constructor
  · rintro ⟨valid, system, mergedValid, queryValid, mergedSystem, querySystem⟩
    rcases (preserves valid system).mp ⟨mergedValid, mergedSystem⟩ with leftPoint | rightPoint
    · exact Or.inl ⟨valid, system, leftPoint.1, queryValid, leftPoint.2, querySystem⟩
    · exact Or.inr ⟨valid, system, rightPoint.1, queryValid, rightPoint.2, querySystem⟩
  · rintro (⟨valid, system, validAt, queryValid, systemAt, querySystem⟩ |
      ⟨valid, system, validAt, queryValid, systemAt, querySystem⟩)
    · have joined := (preserves valid system).mpr (Or.inl ⟨validAt, systemAt⟩)
      exact ⟨valid, system, joined.1, queryValid, joined.2, querySystem⟩
    · have joined := (preserves valid system).mpr (Or.inr ⟨validAt, systemAt⟩)
      exact ⟨valid, system, joined.1, queryValid, joined.2, querySystem⟩

#print axioms merge_result_preserves_window_visibility
#print axioms erasure_masks_closed_rectangles
#print axioms ordinary_event_needs_overlap

open RTDB.Query.OuterJoin (Truth accepts conjunction accepts_conjunction)

variable {Key Value : Type}

/-- Admitting a key retains its entire erase history, including markers above the query cut. -/
private theorem scopedLive [DecidableEq Key] (events : List (Event Key Value))
    (basis : Basis) (candidate : Key → Bool) :
    liveAdmitted (events.filter fun e => candidate e.iid) basis =
      (liveAdmitted events basis).filter (fun e => candidate e.iid) := by
  let keep := fun e : Event Key Value => candidate e.iid
  let observed := events.filter (atAdmission basis)
  have commute (xs : List (Event Key Value)) (p : Event Key Value → Bool) :
      (xs.filter keep).filter p = (xs.filter p).filter keep := by
    simp [List.filter_filter, Bool.and_comm]
  unfold liveAdmitted
  rw [commute events (atAdmission basis), ← commute observed (liveIn observed basis)]
  apply List.filter_congr
  intro event member
  have kept : candidate event.iid = true := (List.mem_filter.mp member).2
  have same : (observed.filter keep).any (erases · event) = observed.any (erases · event) := by
    rw [List.any_filter]
    congr 1
    funext marker
    by_cases eq : marker.iid = event.iid <;> simp [keep, erases, eq, kept]
  change liveIn (observed.filter keep) basis event = liveIn observed basis event
  simp only [liveIn, same]

private theorem scopedProjection (rows : List (Row Key Value)) (window : Window)
    (candidate : Key → Bool) :
    (rows.filter fun r => candidate r.iid).filterMap (project window) =
      (rows.filterMap (project window)).filter (fun r => candidate r.iid) := by
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    cases h : project window row with
    | none => cases kept : candidate row.iid <;> simp [kept, h, ih]
    | some out =>
      have same := (Row.ordinal_sound h).2.1
      cases kept : candidate row.iid <;> simp [kept, h, same, ih]

/-- Whole-IID restriction commutes with the ordered reference, including clipping and splitting. -/
theorem scopedAnswer [DecidableEq Key] [Ord Key] {events : List (Event Key Value)}
    (basis : Basis) (window : Window) (candidate : Key → Bool)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    capturedAnswer (events.filter fun e => candidate e.iid) basis window =
      (capturedAnswer events basis window).filter (fun r => candidate r.iid) := by
  unfold capturedAnswer
  rw [← scopedProjection]
  congr 1
  let keep := fun e : Event Key Value => candidate e.iid
  let live := liveAdmitted events basis
  let render := fun (xs : List (Event Key Value)) (event : Event Key Value) =>
    rowsFor event (xs.filter fun later => later.iid == event.iid && event.earlier later)
  unfold admittedRows
  rw [liveOrder basis (ordered.filter keep), liveOrder basis ordered, scopedLive, List.filter_flatMap]
  change (live.filter keep).flatMap (render (live.filter keep)) =
    live.flatMap (fun e => (render live e).filter fun r => candidate r.iid)
  suffices ∀ xs : List (Event Key Value), (xs.filter keep).flatMap (render (live.filter keep)) =
      xs.flatMap (fun e => (render live e).filter fun r => candidate r.iid) from this live
  intro xs
  induction xs with
  | nil => rfl
  | cons event rest ih =>
    have identity : ∀ r ∈ render live event, r.iid = event.iid := fun _ h => rowsFor_iid h
    cases chosen : keep event with
    | false =>
      have drop : (render live event).filter (fun r => candidate r.iid) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro r hr
        simp [identity r hr, show candidate event.iid = false from chosen]
      simp [chosen, drop, ih]
    | true =>
      have retain : (render live event).filter (fun r => candidate r.iid) = render live event := by
        apply List.filter_eq_self.mpr
        intro r hr
        simp [identity r hr, show candidate event.iid = true from chosen]
      have same : render (live.filter keep) event = render live event := by
        unfold render
        congr 1
        rw [List.filter_filter]
        apply List.filter_congr
        intro later _
        by_cases eq : later.iid = event.iid <;>
          simp [keep, eq, show candidate event.iid = true from chosen]
      simp [chosen, retain, same, ih]

/-- A successful SQL evaluation keeps only true, after winner visibility and key confinement. -/
def selected (scope : Key → Bool) (visible : Row Key Value → Bool)
    (predicate : Row Key Value → Truth) (row : Row Key Value) : Bool :=
  (scope row.iid && visible row) && accepts (predicate row)

/-- The obligation is local to occurrences that survive the residual. -/
def Covers {α : Type} (rows : List α) (keep nominate : α → Bool) : Prop :=
  ∀ row ∈ rows, keep row = true → nominate row = true

theorem filter_exact_iff {α : Type} (rows : List α) (keep nominate : α → Bool) :
    (rows.filter nominate).filter keep = rows.filter keep ↔ Covers rows keep nominate := by
  have commute : (rows.filter nominate).filter keep = (rows.filter keep).filter nominate := by
    simp [List.filter_filter, Bool.and_comm]
  rw [commute, List.filter_eq_self]
  constructor
  · intro retained row member pass
    exact retained row (List.mem_filter.mpr ⟨member, pass⟩)
  · intro covered row member
    exact covered row (List.mem_filter.mp member).1 (List.mem_filter.mp member).2

/-- The first candidate reaching the clipped lower endpoint decides the
whole closed interval. Equal candidates do not change the answer. -/
theorem confined_seek (keys : List Nat) (lo hi first last : Nat)
    (sorted : keys.Pairwise (· ≤ ·)) :
    ((keys.dropWhile (fun i => decide (i < max lo first))).head?.any
      (fun i => decide (i ≤ min hi last))) = true ↔
      ∃ i ∈ keys, lo ≤ i ∧ i ≤ hi ∧ first ≤ i ∧ i ≤ last := by
  induction keys with
  | nil => simp
  | cons i rest ih =>
    obtain ⟨later, tail⟩ := List.pairwise_cons.mp sorted
    by_cases small : i < max lo first
    · simp only [List.dropWhile, decide_eq_true small, ↓reduceIte, ih tail]
      constructor
      · rintro ⟨j, hj, inside⟩
        exact ⟨j, List.mem_cons_of_mem _ hj, inside⟩
      · rintro ⟨j, hj, inside⟩
        rcases List.mem_cons.mp hj with rfl | member
        · omega
        · exact ⟨j, member, inside⟩
    · simp only [List.dropWhile, decide_eq_false small, Bool.false_eq_true, ↓reduceIte,
        List.head?_cons, Option.any_some, decide_eq_true_eq]
      constructor
      · intro reaches
        exact ⟨i, by simp, by omega⟩
      · rintro ⟨j, hj, inside⟩
        rcases List.mem_cons.mp hj with rfl | member
        · omega
        · have := later j member
          omega

/-- Decide before resolving any row. Even a hidden delete or a later erase
of a selected IID is in a retained path. No assumption on label stability. -/
theorem confined_history (events : List (Event Nat Value)) (keys : List Nat)
    (first last : Nat) (path : Event Nat Value → Nat × Nat)
    (sorted : keys.Pairwise (· ≤ ·))
    (bounds : ∀ e ∈ events, (path e).1 ≤ e.iid ∧ e.iid ≤ (path e).2) :
    let keep := fun e : Event Nat Value =>
      keys.contains e.iid && decide (first ≤ e.iid ∧ e.iid ≤ last)
    let seek := fun e : Event Nat Value =>
      (keys.dropWhile (fun i => decide (i < max (path e).1 first))).head?.any
        (fun i => decide (i ≤ min (path e).2 last))
    (events.filter seek).filter keep = events.filter keep := by
  intro keep seek
  apply (filter_exact_iff _ _ _).mpr
  intro e member chosen
  obtain ⟨key, inside⟩ := Bool.and_eq_true_iff.mp chosen
  exact (confined_seek keys (path e).1 (path e).2 first last sorted).mpr
    ⟨e.iid, List.contains_iff_mem.mp key, (bounds e member).1, (bounds e member).2,
      of_decide_eq_true inside⟩

/-- A soft miss loses the whole speculative batch, including successful
earlier slots. An empty successful group still occupies its position. -/
def morselSelection {α : Type} (keep : α → Bool) : List (Bool × List α) → Option (List α)
  | [] => some []
  | (false, _) :: _ => none
  | (true, rows) :: rest => (morselSelection keep rest).map (rows.filter keep ++ ·)

theorem morsel_selection {α : Type} (keep : α → Bool) (groups : List (Bool × List α)) :
    morselSelection keep groups =
      if groups.all Prod.fst then some ((groups.flatMap Prod.snd).filter keep) else none := by
  induction groups with
  | nil => rfl
  | cons group rest ih =>
    obtain ⟨ready, rows⟩ := group
    cases ready <;> cases h : rest.all Prod.fst <;>
      simp [morselSelection, ih, h, List.filter_append]

/-- The caller may fail on the original input. Only a soft miss uses
that result. A hard error in a worker takes precedence over fallback. -/
theorem morsel_resume {α : Type} (keep : α → Bool) (groups : List (Bool × List α))
    (consumed : Nat) (status : Except ReadFailure Unit)
    (fallback : Except ReadFailure (List α)) :
    let splitAt := fun rows : List α => (rows.take consumed, rows.drop consumed)
    let attempt : Option (Except ReadFailure (List α)) := (morselSelection keep groups).map (fun xs => Except.ok xs)
    (status.bind (fun _ => attempt.getD fallback)).map splitAt =
      (status.bind (fun _ => if groups.all Prod.fst then
        .ok ((groups.flatMap Prod.snd).filter keep) else fallback)).map splitAt := by
  dsimp only
  rw [morsel_selection]
  cases groups.all Prod.fst <;> rfl

theorem confined_morsel_controls :
    let keys := [1, 9]
    (keys.dropWhile (· < 2)).head?.any (· ≤ 8) = false ∧
    morselSelection (· == 1) [(true, [1]), (false, [1]), (true, [1])] = none ∧
    morselSelection (· == 1) [(true, [1, 1]), (true, [9]), (true, [1])] = some [1, 1, 1] ∧
    morselSelection (· == 1) [(true, [9])] = some [] := by decide

#print axioms confined_seek
#print axioms confined_history
#print axioms morsel_selection
#print axioms morsel_resume
#print axioms confined_morsel_controls

/-- Points.retain intersects two necessary conditions without multiplying their witnesses. -/
theorem covers_intersection {α : Type} {rows : List α} {keep left right : α → Bool}
    (l : Covers rows keep left) (r : Covers rows keep right) :
    Covers rows keep (fun x => left x && right x) :=
  fun x hx pass => Bool.and_eq_true_iff.mpr ⟨l x hx pass, r x hx pass⟩

/-- An OR may use a union only when each arm accounts for its own successes. -/
theorem covers_union {α : Type} {rows : List α} {p q left right : α → Bool}
    (l : Covers rows p left) (r : Covers rows q right) :
    Covers rows (fun x => p x || q x) (fun x => left x || right x) := by
  intro x hx pass
  exact Bool.or_eq_true_iff.mpr ((Bool.or_eq_true_iff.mp pass).imp (l x hx) (r x hx))

/-- Strict pruning on the upper timestamp keeps every possible tie.
    The summary obligation concerns stored headers, before any residual. -/
theorem prune_older {α : Type} (headers : List α) (stamp upper : α → Int) (anchor : Int)
    (bounds : ∀ h ∈ headers, stamp h ≤ upper h) :
    (headers.filter fun h => decide (anchor ≤ upper h)).filter (fun h => decide (anchor ≤ stamp h)) =
      headers.filter (fun h => decide (anchor ≤ stamp h)) := by
  apply (filter_exact_iff _ _ _).mpr
  intro h member pass
  exact decide_eq_true (Int.le_trans (of_decide_eq_true pass) (bounds h member))

/-- Coverage is necessary as well as sufficient. A missing qualifying key cannot certify empty. -/
theorem filtered_fold_exact_iff [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {events : List (Event Key Value)} (basis : Basis) (window : Window)
    (candidate scope : Key → Bool) (visible : Row Key Value → Bool)
    (predicate : Row Key Value → Truth) (ready : Except ReadFailure Unit)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    let keep := selected scope visible predicate
    let expected := (capturedAnswer events basis window).filter keep
    (completeRead ready (fold (events.filter fun e => candidate e.iid) basis window)).map
      (fun rows => rows.filter keep) = .ok expected ↔
      ready = .ok () ∧ Covers (capturedAnswer events basis window) keep (fun r => candidate r.iid) := by
  dsimp only
  rw [fold_eq_rows basis window (ordered.filter (fun e => candidate e.iid)), scopedAnswer basis window candidate ordered]
  cases ready with
  | error failure => simp [completeRead, Except.map]
  | ok doneValue =>
    cases doneValue
    simp only [completeRead, Except.mapError, Except.map, Except.ok.injEq, filter_exact_iff]
    exact ⟨fun covered => ⟨trivial, covered⟩, fun h => h.2⟩

/-- FilteredScan retains handles before gathering the payload. BatchFilter retains gathered rows. -/
theorem before_gather (handles : List Handle) (gather : Handle → Row Key Value)
    (columns : Handle → Input) (projectInputs : Row Key Value → Input) (evaluate : Input → Truth)
    (binds : ∀ h ∈ handles, columns h = projectInputs (gather h)) :
    (handles.filter fun h => accepts (evaluate (columns h))).map gather =
      (handles.map gather).filter (fun r => accepts (evaluate (projectInputs r))) := by
  induction handles with
  | nil => rfl
  | cons h rest ih =>
    have head := binds h (by simp)
    have tail := ih (fun x hx => binds x (by simp [hx]))
    cases pass : accepts (evaluate (projectInputs (gather h))) <;> simp [head, pass, tail]

/-- Each resolved handle is appended to the one group indexed by its active page. -/
def byPage (source : Handle → Nat) (pages : List Nat) (rows : List Handle) :=
  pages.flatMap fun page => rows.filter fun row => source row == page

private theorem groupAbsent (source : Handle → Nat) (pages : List Nat) (row : Handle) (rest : List Handle)
    (absent : source row ∉ pages) :
    byPage source pages (row :: rest) = byPage source pages rest := by
  induction pages with
  | nil => rfl
  | cons page pages ih =>
    have different : source row ≠ page := fun eq => absent (List.mem_cons.mpr (Or.inl eq))
    have missing : source row ∉ pages := fun h => absent (List.mem_cons_of_mem _ h)
    have tail := ih missing
    simp only [byPage, List.flatMap_cons] at tail ⊢
    rw [tail]
    simp [different]

private theorem groupCons (source : Handle → Nat) (pages : List Nat) (row : Handle) (rest : List Handle)
    (unique : pages.Nodup) (present : source row ∈ pages) :
    (byPage source pages (row :: rest)).Perm (row :: byPage source pages rest) := by
  induction pages with
  | nil => simp at present
  | cons page pages ih =>
    obtain ⟨absent, distinct⟩ := List.nodup_cons.mp unique
    by_cases same : source row = page
    · have unchanged := groupAbsent source pages row rest (by rw [same]; exact absent)
      simp only [byPage, List.flatMap_cons] at unchanged ⊢
      rw [unchanged]
      simp [same]
    · have later : source row ∈ pages := (List.mem_cons.mp present).resolve_left same
      have move := (ih distinct later).append_left (rest.filter fun r => source r == page)
      simpa [byPage, same] using move.trans List.perm_middle

theorem grouped_filter (source : Handle → Nat) (pages : List Nat) (resolved : List Handle)
    (unique : pages.Nodup) (covered : ∀ row ∈ resolved, source row ∈ pages)
    (keep : Handle → Bool) :
    (byPage source pages resolved).filter keep = byPage source pages (resolved.filter keep) ∧
      ((byPage source pages resolved).filter keep).Perm (resolved.filter keep) := by
  constructor
  · simp [byPage, List.filter_flatMap, List.filter_filter, Bool.and_comm]
  · suffices (byPage source pages resolved).Perm resolved from this.filter keep
    induction resolved with
    | nil =>
      clear unique covered
      induction pages with
      | nil => exact List.Perm.refl _
      | cons page pages ih => simp [byPage]
    | cons row rest ih =>
      exact (groupCons source pages row rest unique (covered row (by simp))).trans
        ((ih (fun r hr => covered r (by simp [hr]))).cons row)

/-- resolve_task enumerates active slots, even if different slots name equal sources. -/
theorem active_groups {n : Nat} (slot : Handle → Fin n) (resolved : List Handle)
    (keep : Handle → Bool) :
    ((byPage (fun h => (slot h).val) (List.range n) resolved).filter keep).Perm
      (resolved.filter keep) :=
  (grouped_filter (fun h => (slot h).val) (List.range n) resolved List.nodup_range
    (fun h _ => List.mem_range.mpr (slot h).isLt) keep).2

theorem pushed_conjunct (rows : List (Row Key Value)) (p q : Row Key Value → Truth) :
    ((rows.filter fun r => accepts (p r)).filter fun r => accepts (conjunction (p r) (q r))) =
      rows.filter (fun r => accepts (conjunction (p r) (q r))) := by
  apply (filter_exact_iff _ _ _).mpr
  intro row _ pass
  dsimp only at pass
  rw [accepts_conjunction] at pass
  exact (Bool.and_eq_true_iff.mp pass).1

theorem scope_covers_selected (rows : List (Row Key Value)) (scope : Key → Bool)
    (visible : Row Key Value → Bool) (predicate : Row Key Value → Truth) :
    Covers rows (selected scope visible predicate) (fun r => scope r.iid) := by
  intro row _ accepted
  exact (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp accepted).1).1

/-- Retaining in-scope points cannot repair a missing offer or require an out-of-scope hit. -/
theorem intersect_scope_iff (rows : List (Row Key Value)) (scope offer : Key → Bool)
    (visible : Row Key Value → Bool) (predicate : Row Key Value → Truth) :
    Covers rows (selected scope visible predicate) (fun r => scope r.iid && offer r.iid) ↔
      Covers rows (selected scope visible predicate) (fun r => offer r.iid) := by
  constructor
  · exact fun both r hr pass => (Bool.and_eq_true_iff.mp (both r hr pass)).2
  · exact covers_intersection (scope_covers_selected rows scope visible predicate)

/-- Required slots come from the plan, independently of the returned page stream.
    An observed error survives even if no row would pass the residual. -/
def slotsReady (load : Nat → Option (Except ReadFailure Unit)) : List Nat → Except ReadFailure Unit
  | [] => .ok ()
  | slot :: rest =>
    match load slot with
    | none => .error .unreadablePage
    | some (.error failure) => .error failure
    | some (.ok ()) => slotsReady load rest

theorem slotsReady_iff (load : Nat → Option (Except ReadFailure Unit)) (slots : List Nat) :
    slotsReady load slots = .ok () ↔ ∀ i ∈ slots, load i = some (.ok ()) := by
  induction slots with
  | nil => simp [slotsReady]
  | cons i rest ih =>
    cases h : load i with
    | none => simp [slotsReady, h]
    | some result =>
      cases result with
      | error failure => simp [slotsReady, h]
      | ok doneValue => cases doneValue; simp [slotsReady, h, ih]

theorem projected_fold_iff [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {events : List (Event Key Value)} (basis : Basis) (window : Window)
    (scope offer : Key → Bool) (visible : Row Key Value → Bool) (predicate : Row Key Value → Truth)
    (count : Nat) (load : Nat → Option (Except ReadFailure Unit))
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    let keep := selected scope visible predicate
    (completeRead (slotsReady load (List.range count))
      (fold (events.filter fun e => scope e.iid && offer e.iid) basis window)).map
        (fun rows => rows.filter keep) = .ok ((capturedAnswer events basis window).filter keep) ↔
      (∀ i < count, load i = some (.ok ())) ∧
        Covers (capturedAnswer events basis window) keep (fun r => offer r.iid) := by
  simpa only [slotsReady_iff, List.mem_range, intersect_scope_iff] using
    filtered_fold_exact_iff basis window (fun k => scope k && offer k) scope visible predicate
      (slotsReady load (List.range count)) ordered

/-- The first partition enumerates definitions. A name lookup on every other
    captured partition must return the entire definition, including its spec. -/
theorem common_declaration {Decl Partition : Type} [DecidableEq Decl]
    (first : List Decl) (rest : List Partition) (lookup : Partition → Decl → Option Decl)
    (d : Decl) :
    d ∈ first.filter (fun x => rest.all fun p => decide (lookup p x = some x)) ↔
      d ∈ first ∧ ∀ p ∈ rest, lookup p d = some d := by
  simp [List.mem_filter, List.all_eq_true]

/-- Membership after place/range union and IID insertion.
    Without a usable bound every posting in the selected family participates. -/
def postingOffer {Atom : Type} [DecidableEq Key] (entries : List (Key × Atom))
    (bound : Option (Atom → Bool)) (k : Key) : Bool :=
  decide (k ∈ (entries.filter fun entry => (bound.getD (fun _ => true)) entry.2).map Prod.fst)

/-- Signed-section fidelity is stated before SQL evaluation, on indexable
    source rectangles meeting the window. Range soundness is a scalar law.
    Neither premise mentions the final candidate set or its multiplicity. -/
theorem posting_fold [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {Atom : Type} {events : List (Event Key Value)}
    (basis : Basis) (window : Window) (scope : Key → Bool) (visible : Row Key Value → Bool)
    (predicate : Row Key Value → Truth) (encode : Value → Option Atom)
    (entries : List (Key × Atom)) (bound : Option (Atom → Bool))
    (count : Nat) (load : Nat → Option (Except ReadFailure Unit))
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (stored : ∀ source ∈ admittedRows events basis, project window source ≠ none →
      ∀ atom, encode source.value = some atom → (source.iid, atom) ∈ entries)
    (scalar : ∀ r, accepts (predicate r) = true →
      ∃ atom, encode r.value = some atom ∧ (bound.getD (fun _ => true)) atom = true) :
    let keep := selected scope visible predicate
    (completeRead (slotsReady load (List.range count))
      (fold (events.filter fun e => scope e.iid && postingOffer entries bound e.iid) basis window)).map
        (fun rows => rows.filter keep) = .ok ((capturedAnswer events basis window).filter keep) ↔
      ∀ i < count, load i = some (.ok ()) := by
  refine (projected_fold_iff basis window scope (postingOffer entries bound)
    visible predicate count load ordered).trans ?_
  refine ⟨fun h => h.1, fun ready => ⟨ready, ?_⟩⟩
  intro r member pass
  unfold capturedAnswer at member
  obtain ⟨source, raw, projected⟩ := List.mem_filterMap.mp member
  obtain ⟨_, key, value⟩ := Row.ordinal_sound projected
  obtain ⟨atom, encoded, inside⟩ := scalar r (Bool.and_eq_true_iff.mp pass).2
  rw [value] at encoded
  have found := stored source raw (by simp [projected]) atom encoded
  unfold postingOffer
  exact decide_eq_true (List.mem_map.mpr
    ⟨(source.iid, atom), List.mem_filter.mpr ⟨found, inside⟩, key.symm⟩)

/-- A direct column copy is total and independent of the occurrence position.
    The second component is private cursor state, not another disclosed batch. -/
theorem positional_slice {α β : Type} (rows : List α) (pick : α → β)
    (offset fetch consumed : Nat) :
    let early := ((rows.map pick).drop offset).take fetch
    let late := ((rows.drop offset).take fetch).map pick
    (late.take consumed, late.drop consumed) = (early.take consumed, early.drop consumed) ∧
      late.length = min fetch (rows.length - offset) := by
  dsimp only
  constructor
  · simp only [List.map_take, List.map_drop]
  · rw [List.length_map, List.length_take, List.length_drop]

/-- Merge complete streams before slicing. No injectivity of disclosure or distinctness
    of rows is required. A failed required slot cannot be hidden by an empty page. -/
theorem posting_page [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {Atom : Type} {events : List (Event Key Value)}
    (basis : Basis) (window : Window) (scope : Key → Bool) (visible : Row Key Value → Bool)
    (predicate : Row Key Value → Truth) (encode : Value → Option Atom)
    (entries : List (Key × Atom)) (bound : Option (Atom → Bool))
    (count : Nat) (load : Nat → Option (Except ReadFailure Unit))
    {Output : Type} (pick : Row Key Value → Output) (le : Row Key Value → Row Key Value → Bool)
    (peer : List (Row Key Value)) (offset fetch consumed : Nat)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (stored : ∀ source ∈ admittedRows events basis, project window source ≠ none →
      ∀ atom, encode source.value = some atom → (source.iid, atom) ∈ entries)
    (scalar : ∀ r, accepts (predicate r) = true →
      ∃ atom, encode r.value = some atom ∧ (bound.getD (fun _ => true)) atom = true) :
    let keep := selected scope visible predicate
    let orderedRows := fun rows => List.merge (List.mergeSort rows le) (peer.mergeSort le) le
    let expected := (((orderedRows ((capturedAnswer events basis window).filter keep)).map pick).drop offset).take fetch
    ((completeRead (slotsReady load (List.range count))
      (fold (events.filter fun e => scope e.iid && postingOffer entries bound e.iid) basis window)).map
        (fun rows => rows.filter keep)).map (fun rows =>
          let page := (((orderedRows rows).drop offset).take fetch).map pick
          (page.take consumed, page.drop consumed)) =
      match slotsReady load (List.range count) with
      | .error failure => .error (.inl failure)
      | .ok () => .ok (expected.take consumed, expected.drop consumed) := by
  dsimp only
  cases ready : slotsReady load (List.range count) with
  | error failure => rfl
  | ok doneValue =>
    cases doneValue
    have loaded : ∀ i < count, load i = some (.ok ()) := by
      simpa only [slotsReady_iff, List.mem_range] using ready
    have exactRows := (posting_fold basis window scope visible predicate encode entries bound
      count load ordered stored scalar).mpr loaded
    rw [ready] at exactRows
    rw [exactRows]
    let winners := (capturedAnswer events basis window).filter (selected scope visible predicate)
    exact congrArg Except.ok (positional_slice
      (List.merge (winners.mergeSort le) (peer.mergeSort le) le) pick offset fetch consumed).1

/-- The caller supplies only the slot map and a total predicate on its output.
    The input predicate is derived by substitution, including repeated slots. -/
theorem positional_selection_slice {α β : Type} (rows : List α) (pick : α → β)
    (test : β → Truth) (offset fetch consumed : Nat) :
    let pushed := rows.filter fun row => accepts (test (pick row))
    let early := (((rows.map pick).filter fun out => accepts (test out)).drop offset).take fetch
    let late := ((pushed.drop offset).take fetch).map pick
    (late.take consumed, late.drop consumed) = (early.take consumed, early.drop consumed) ∧
      late.length = min fetch (pushed.length - offset) := by
  dsimp only
  rw [List.filter_map]
  exact positional_slice _ pick offset fetch consumed

/-- Group only resolved occurrences. The peer is already read, and each occurrence
    names one active slot. Restore the complete order before merging or disclosing. -/
theorem grouped_posting_page [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {Atom Output : Type} {events : List (Event Key Value)}
    (basis : Basis) (window : Window) (scope : Key → Bool) (visible : Row Key Value → Bool)
    (predicate : Row Key Value → Truth) (encode : Value → Option Atom)
    (entries : List (Key × Atom)) (bound : Option (Atom → Bool))
    (count : Nat) (load : Nat → Option (Except ReadFailure Unit))
    (pick : Row Key Value → Output) (order : RTDB.Repr.Layout.OrderedRead.Order (Row Key Value))
    {n : Nat} (slot : Row Key Value → Fin n) (peer : List (Row Key Value))
    (offset fetch consumed : Nat)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (stored : ∀ source ∈ admittedRows events basis, project window source ≠ none →
      ∀ atom, encode source.value = some atom → (source.iid, atom) ∈ entries)
    (scalar : ∀ r, accepts (predicate r) = true →
      ∃ atom, encode r.value = some atom ∧ (bound.getD (fun _ => true)) atom = true) :
    let keep := selected scope visible predicate
    let grouped := byPage (fun r => (slot r).val) (List.range n) (peer.filter keep)
    let combine := fun rows other => List.merge (List.mergeSort rows order.le)
      (List.mergeSort other order.le) order.le
    let expected := (((combine ((capturedAnswer events basis window).filter keep) (peer.filter keep)).map pick).drop offset).take fetch
    ((completeRead (slotsReady load (List.range count))
      (fold (events.filter fun e => scope e.iid && postingOffer entries bound e.iid) basis window)).map
        (fun rows => rows.filter keep)).map (fun rows =>
          let page := (((combine rows grouped).drop offset).take fetch).map pick
          (page.take consumed, page.drop consumed)) =
      match slotsReady load (List.range count) with
      | .error failure => .error (.inl failure)
      | .ok () => .ok (expected.take consumed, expected.drop consumed) := by
  let keep := selected scope visible predicate
  let grouped := byPage (fun r => (slot r).val) (List.range n) (peer.filter keep)
  have groups := grouped_filter (fun r => (slot r).val) (List.range n) peer
    List.nodup_range (fun r _ => List.mem_range.mpr (slot r).isLt) keep
  have perm : grouped.Perm (peer.filter keep) := by
    unfold grouped
    rw [← groups.1]
    exact groups.2
  have same : grouped.mergeSort order.le = (peer.filter keep).mergeSort order.le := by
    apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
    · exact fun a b _ _ => order.antisymm a b
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact List.pairwise_mergeSort order.trans order.total _
    · exact (List.mergeSort_perm _ _).trans (perm.trans (List.mergeSort_perm _ _).symm)
  refine Eq.trans (posting_page basis window scope visible predicate encode entries bound
    count load pick order.le grouped offset fetch consumed ordered stored scalar) ?_
  simp only [same]
  rfl

theorem projection_barriers :
    let divide := fun k : Nat => if k == 0 then Except.error () else Except.ok k
    ([0, 1].mapM divide : Except Unit (List Nat)) = .error () ∧
    (([0, 1].filter (· == 1)).mapM divide : Except Unit (List Nat)) = .ok [1] ∧
    (byPage id [0, 1] [1, 0]).take 1 ≠ ([1, 0] : List Nat).take 1 ∧
    slotsReady (fun i => if i == 0 then some (.error .budget) else none) [0, 1] = .error .budget ∧
    slotsReady (fun i => if i == 0 then some (.error .budget) else none) [1, 0] = .error .unreadablePage := by
  exact ⟨rfl, rfl, by decide, rfl, rfl⟩

theorem slice_barriers :
    (([0, 1] : List Nat).filter (· == 1)).take 1 ≠
      (([0, 1] : List Nat).take 1).filter (· == 1) ∧
    (([0, 1] : List Nat).zipIdx.drop 1).map Prod.snd ≠
      ((([0, 1] : List Nat).drop 1).zipIdx).map Prod.snd ∧
    (([0, 1] : List Nat).take 1).drop 1 ≠ (([0, 1] : List Nat).drop 1).take 1 ∧
    (([1, 1, 2] : List Nat).drop 1).take 1 = [1] := by decide

theorem posting_union_needs_residual :
    let entries : List (Nat × Nat) := [(1, 7), (2, 8)] ++ [(1, 7)]
    let winners : List (Nat × Nat) := [(1, 9), (2, 8), (2, 8)]
    let nominated := winners.filter fun row => postingOffer entries none row.1
    nominated = winners ∧
      nominated.filter (fun row => row.2 == 8) = [(2, 8), (2, 8)] ∧
      nominated.filter (fun row => row.2 == 7) = [] := by decide

/-- The selected_ids producer needs only the forward keying law on admitted rows.
    The accepted SQL conjunct binds the ID, independently of any index offer. -/
theorem identity_fold [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {Id : Type} [DecidableEq Id] {events : List (Event Key Value)}
    (basis : Basis) (window : Window) (scope : Key → Bool) (visible : Row Key Value → Bool)
    (predicate : Row Key Value → Truth) (identity : Row Key Value → Id)
    (literals : List Id) (key : Id → Key) (count : Nat) (load : Nat → Option (Except ReadFailure Unit))
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (keyed : ∀ r ∈ capturedAnswer events basis window, key (identity r) = r.iid)
    (guarded : ∀ r ∈ capturedAnswer events basis window,
      accepts (predicate r) = true → identity r ∈ literals) :
    let keep := selected scope visible predicate
    (completeRead (slotsReady load (List.range count))
      (fold (events.filter fun e => scope e.iid && decide (e.iid ∈ literals.map key)) basis window)).map
        (fun rows => rows.filter keep) = .ok ((capturedAnswer events basis window).filter keep) ↔
      ∀ i < count, load i = some (.ok ()) := by
  refine (projected_fold_iff basis window scope (fun k => decide (k ∈ literals.map key))
    visible predicate count load ordered).trans ?_
  refine ⟨fun h => h.1, fun ready => ⟨ready, ?_⟩⟩
  intro r member pass
  have found := guarded r member (Bool.and_eq_true_iff.mp pass).2
  exact decide_eq_true (List.mem_map.mpr ⟨identity r, found, keyed r member⟩)

theorem interrupted_slots :
    slotsReady (fun i => if i == 0 then some (.ok ()) else none) [0, 1] = .error .unreadablePage ∧
    slotsReady (fun _ => some (.error .budget)) [0] = .error .budget := by
  exact ⟨rfl, rfl⟩

theorem confined_filtered_fold [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.OrientedOrd Key]
    {events : List (Event Key Value)} (basis : Basis) (window : Window)
    (scope : Key → Bool) (visible : Row Key Value → Bool) (predicate : Row Key Value → Truth)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    (completeRead (.ok ()) (fold (events.filter fun e => scope e.iid) basis window)).map
      (fun rows => rows.filter (selected scope visible predicate)) =
        .ok ((capturedAnswer events basis window).filter (selected scope visible predicate)) :=
  (filtered_fold_exact_iff basis window scope scope visible predicate (.ok ()) ordered).mpr
    ⟨rfl, scope_covers_selected _ scope visible predicate⟩

theorem superseding_nonmatch_masks_the_old_match :
    let old : Event Nat Nat := ⟨1, ⟨1, 0⟩, .put 7 ⟨0, 5⟩⟩
    let newer : Event Nat Nat := ⟨1, ⟨2, 0⟩, .put 8 ⟨0, 5⟩⟩
    let read := fun events => capturedAnswer (Key := Nat) (Value := Nat) events
      ⟨2, 2, 3⟩ ⟨⟨1, 2⟩, ⟨2, 3⟩, false⟩
    let matchSeven := fun r : Row Nat Nat => r.value == 7
    ((read [old]).filter matchSeven).length = 1 ∧
      (read [old]).filter (fun _ => false) = [] ∧
      ((read [newer, old]).filter matchSeven) = [] ∧
      (read [newer, old]).map Row.value = [8] := by
  let old : Event Nat Nat := ⟨1, ⟨1, 0⟩, .put 7 ⟨0, 5⟩⟩
  let newer : Event Nat Nat := ⟨1, ⟨2, 0⟩, .put 8 ⟨0, 5⟩⟩
  have two : (liveAdmitted [newer, old] ⟨2, 2, 3⟩).mergeSort newestFirst = [newer, old] := by
    change [newer, old].mergeSort newestFirst = _
    rw [List.mergeSort_pair]
    rfl
  have run (later : List (Event Nat Nat)) (shape : later = [] ∨ later = [newer]) :
      canonicalCeiling ⟨0, 5⟩ later = [(⟨0, 5⟩, sysTo later 0)] := by
    have cells : canonicalCeiling ⟨0, 5⟩ later =
        Segments.coalesce ((Segments.adjacentCells ([0, 5] : List Int).mergeSort).map
          (fun cell => (cell, sysTo later cell.lo))) := by
      rcases shape with rfl | rfl <;> rfl
    rw [cells, List.mergeSort_pair]
    rfl
  have before : rowsFor old [] = [⟨1, ⟨1, 0⟩, 7, ⟨0, 5⟩, ⟨1, tMax⟩⟩] := by
    simp only [rowsFor, old, run [] (.inl rfl)]
    rfl
  have replaced : rowsFor old [newer] = [⟨1, ⟨1, 0⟩, 7, ⟨0, 5⟩, ⟨1, 2⟩⟩] := by
    simp only [rowsFor, old, run [newer] (.inr rfl)]
    rfl
  have latest : rowsFor newer [] = [⟨1, ⟨2, 0⟩, 8, ⟨0, 5⟩, ⟨2, tMax⟩⟩] := by
    simp only [rowsFor, newer, run [] (.inl rfl)]
    rfl
  have one : admittedRows [old] ⟨2, 2, 3⟩ = rowsFor old [] := by
    unfold admittedRows
    have single : (liveAdmitted [old] ⟨2, 2, 3⟩).mergeSort newestFirst = [old] := by
      change [old].mergeSort newestFirst = _
      rw [List.mergeSort_singleton]
    rw [single]
    change rowsFor old [] ++ [] = _
    rw [List.append_nil]
  have both : admittedRows [newer, old] ⟨2, 2, 3⟩ = rowsFor newer [] ++ rowsFor old [newer] := by
    unfold admittedRows
    rw [two]
    change rowsFor newer [] ++ (rowsFor old [newer] ++ []) = _
    rw [List.append_nil]
  simp only [capturedAnswer]
  rw [one, both, before, latest, replaced]
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem equal_page_maximum_cannot_be_pruned :
    [(5, 2), (5, 1)].filter (fun h : Nat × Nat => decide (5 ≤ h.1)) = [(5, 2), (5, 1)] ∧
    [(5, 2), (5, 1)].filter (fun h : Nat × Nat => decide (5 < h.1)) = [] := by decide

theorem omitted_hit_and_repeated_slots :
    ([1, 2, 1].filter (fun x : Nat => x == 2)).filter (fun x => x == 1) ≠
      [1, 2, 1].filter (fun x : Nat => x == 1) ∧
    byPage id [0, 1] [1, 0, 1] = [0, 1, 1] ∧
    byPage id [0, 1, 1] [1, 0, 1] = [0, 1, 1, 1, 1] := by decide

#print axioms common_declaration
#print axioms posting_fold
#print axioms positional_slice
#print axioms posting_page
#print axioms positional_selection_slice
#print axioms grouped_posting_page
#print axioms projection_barriers
#print axioms slice_barriers
#print axioms posting_union_needs_residual
#print axioms slotsReady_iff
#print axioms projected_fold_iff
#print axioms interrupted_slots
#print axioms equal_page_maximum_cannot_be_pruned
#print axioms omitted_hit_and_repeated_slots
#print axioms filter_exact_iff
#print axioms covers_intersection
#print axioms covers_union
#print axioms identity_fold
#print axioms prune_older
#print axioms active_groups
#print axioms intersect_scope_iff
#print axioms superseding_nonmatch_masks_the_old_match
#print axioms confined_filtered_fold
#print axioms scope_covers_selected
#print axioms scopedAnswer
#print axioms filtered_fold_exact_iff
#print axioms before_gather
#print axioms grouped_filter
#print axioms pushed_conjunct

end RTDB.Query.SearchVisibility
