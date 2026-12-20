import Logkeeper.Fold
import RTDB.Core.Temporal.Ref
import RTDB.Core.Temporal.Ceiling

namespace RTDB.Core.Temporal

open RTDB.Core (tMax Span)

private theorem foldCeilingAfter (events : List (Event Key Value)) (initial valid system : Int) :
    system < events.foldl (fun ceiling event => if event.covers valid then min ceiling event.time else ceiling)
      initial ↔ system < initial ∧ ∀ event ∈ events, event.covers valid = true → system < event.time := by
  induction events generalizing initial with
  | nil => simp
  | cons event remaining ih =>
    simp only [List.foldl_cons, ih, List.forall_mem_cons]
    by_cases cover : event.covers valid = true
    · simp [cover, Int.lt_min, and_assoc]
    · simp [cover]

theorem sysTo_after (events : List (Event Key Value)) (point system : Int) :
    system < sysTo events point ↔
      system < tMax ∧ ∀ event ∈ events, event.covers point = true → system < event.time :=
  foldCeilingAfter events tMax point system

theorem ceiling_step_matches_later_events (later : List (Event Key Value)) (event : Event Key Value)
    {span : Span} (validSpan : event.op.valid = some span)
    (bounded : event.time ≤ tMax) (ordered : ∀ future ∈ later, event.time ≤ future.time) :
    overwrite (sysTo later) span event.time = sysTo (later ++ [event]) := by
  funext point
  rw [overwrite]
  have appended : sysTo (later ++ [event]) point =
      if span.mem point then min (sysTo later point) event.time else sysTo later point := by
    simp only [sysTo, Logkeeper.Fold.machine_checkpoint, List.foldl_cons, List.foldl_nil, Event.covers,
      validSpan, Option.any_some, decide_eq_true_eq]
  rw [appended]
  by_cases covers : span.mem point
  · have priorBefore : event.time - 1 < sysTo later point := by
      rw [sysTo, foldCeilingAfter]
      exact ⟨by omega, fun future member _ => by have := ordered future member; omega⟩
    have priorAtLeast : event.time ≤ sysTo later point := by omega
    simp [covers, Int.min_eq_right priorAtLeast]
  · simp [covers]

theorem canonicalCeiling_overwrite {domain change : Span} (proper : domain.lo ≤ domain.hi)
    (later : List (Event Key Value)) (event : Event Key Value)
    (validSpan : event.op.valid = some change) (bounded : event.time ≤ tMax)
    (ordered : ∀ future ∈ later, event.time ≤ future.time) (point limit : Int) :
    Segments.covered point limit (canonicalCeiling domain (later ++ [event])) ↔
      domain.mem point ∧ overwrite (sysTo later) change event.time point = limit := by
  rw [canonicalCeiling_spec proper, ceiling_step_matches_later_events later event validSpan bounded ordered]

private def eligible [DecidableEq Key] (iid : Key) (system valid : Int)
    (event : Event Key Value) : Bool :=
  event.iid == iid && event.time ≤ system && event.covers valid

private theorem eligible_iff [DecidableEq Key] {iid : Key} {event : Event Key Value} :
    eligible iid system valid event = true ↔
      event.iid = iid ∧ event.time ≤ system ∧ event.covers valid = true := by
  simp [eligible, and_assoc]

private theorem earlier_before [Ord Key] [Std.LawfulEqOrd Key]
    {event newer : Event Key Value} (sameIid : newer.iid = event.iid)
    (earlier : event.earlier newer = true) : newestFirst event newer = false := by
  have sameOrder : compare event.iid newer.iid = .eq := Std.LawfulEqOrd.compare_eq_iff_eq.mpr sameIid.symm
  simp [newestFirst, sameOrder, earlier]

private theorem newest_or_earlier [Ord Key] [Std.LawfulEqOrd Key]
    {event newer : Event Key Value} (sameIid : newer.iid = event.iid)
    (unique : newestFirst event newer = true → newestFirst newer event = true → event = newer)
    (newest : newestFirst newer event = true) : event = newer ∨ event.earlier newer = true := by
  by_cases earlier : event.earlier newer = true
  · exact Or.inr earlier
  · have sameOrder : compare event.iid newer.iid = .eq := Std.LawfulEqOrd.compare_eq_iff_eq.mpr sameIid.symm
    exact Or.inl (unique (by simp [newestFirst, sameOrder, earlier]) newest)

theorem winner_iff_latest [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]
    (events : List (Event Key Value)) (basis : Basis) (event : Event Key Value) (system valid : Int)
    (transitive : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ liveEvents events basis → b ∈ liveEvents events basis →
      newestFirst a b → newestFirst b a → a = b) :
    winner events basis event.iid system valid = some event ↔
      event ∈ liveEvents events basis ∧ event.time ≤ system ∧ event.covers valid = true ∧
        ∀ newer ∈ liveEvents events basis, newer.iid = event.iid →
          event.earlier newer = true → newer.covers valid = true → system < newer.time := by
  let candidates := (liveEvents events basis).filter (eligible event.iid system valid)
  change (candidates.mergeSort newestFirst).head? = some event ↔ _
  have sorted := List.pairwise_mergeSort transitive total candidates
  cases members : candidates.mergeSort newestFirst with
  | nil =>
    simp only [List.head?_nil, reduceCtorEq, false_iff]
    rintro ⟨live, preceding, contains, _⟩
    have included : event ∈ candidates := List.mem_filter.mpr ⟨live,
      eligible_iff.mpr ⟨rfl, preceding, contains⟩⟩
    have : event ∈ candidates.mergeSort newestFirst := List.mem_mergeSort.mpr included
    simp [members] at this
  | cons first tail =>
    rw [members, List.pairwise_cons] at sorted
    have firstIncluded : first ∈ candidates := by
      apply (List.mem_mergeSort (le := newestFirst)).mp
      rw [members]
      exact List.mem_cons_self
    obtain ⟨firstLive, firstEligible⟩ := List.mem_filter.mp firstIncluded
    obtain ⟨sameIid, firstTime, firstCovers⟩ := eligible_iff.mp firstEligible
    simp only [List.head?_cons, Option.some.injEq]
    constructor
    · intro equal
      subst first
      refine ⟨firstLive, firstTime, firstCovers, ?_⟩
      intro newer newerLive same earlier covers
      by_cases after : system < newer.time
      · exact after
      · have included : newer ∈ candidates := List.mem_filter.mpr
          ⟨newerLive, eligible_iff.mpr ⟨same, Int.not_lt.mp after, covers⟩⟩
        have added := (List.mem_mergeSort (le := newestFirst)).mpr included
        rw [members, List.mem_cons] at added
        rcases added with rfl | inTail
        · simp [Event.earlier] at earlier
        · have before := sorted.1 newer inTail
          rw [earlier_before same earlier] at before
          contradiction
    · rintro ⟨live, _, _, latest⟩
      have included : event ∈ candidates := List.mem_filter.mpr
        ⟨live, eligible_iff.mpr ⟨rfl, ‹event.time ≤ system›, ‹event.covers valid = true›⟩⟩
      have added := (List.mem_mergeSort (le := newestFirst)).mpr included
      rw [members, List.mem_cons] at added
      rcases added with same | inTail
      · exact same.symm
      · rcases newest_or_earlier sameIid (unique event first live firstLive) (sorted.1 event inTail)
          with same | newer
        · exact same.symm
        · exact False.elim (Int.not_lt.mpr firstTime (latest first firstLive sameIid newer firstCovers))

private def laterFor [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis)
    (event : Event Key Value) : List (Event Key Value) :=
  ((liveEvents events basis).mergeSort newestFirst).filter
    (fun candidate => candidate.iid == event.iid && event.earlier candidate)

private theorem mem_laterFor [DecidableEq Key] [Ord Key]
    {events : List (Event Key Value)} {event newer : Event Key Value} :
    newer ∈ laterFor events basis event ↔
      newer ∈ liveEvents events basis ∧ newer.iid = event.iid ∧ event.earlier newer = true := by
  simp [laterFor]

private theorem rowAtPoint_iff_winner [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]
    (events : List (Event Key Value)) (basis : Basis) (event : Event Key Value) (system point : Int)
    (operation : event.op = .put value valid) (proper : valid.lo ≤ valid.hi)
    (live : event ∈ liveEvents events basis) (addressable : system < tMax)
    (transitive : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ liveEvents events basis → b ∈ liveEvents events basis →
      newestFirst a b → newestFirst b a → a = b) :
    (∃ row ∈ rowsFor event (laterFor events basis event), row.valid.mem point ∧ row.system.mem system) ↔
      winner events basis event.iid system point = some event := by
  rw [rowsFor_covers operation proper, winner_iff_latest _ _ _ _ _ transitive total unique,
    sysTo, foldCeilingAfter]
  have covers : event.covers point = true ↔ valid.mem point := by
    simp [Event.covers, operation, Operation.valid]
  constructor
  · rintro ⟨inside, begins, _, later⟩
    exact ⟨live, begins, covers.mpr inside, fun newer newerLive same earlier hits =>
      later newer (mem_laterFor.mpr ⟨newerLive, same, earlier⟩) hits⟩
  · rintro ⟨_, begins, inside, latest⟩
    refine ⟨covers.mp inside, begins, addressable, ?_⟩
    intro newer member hits
    obtain ⟨newerLive, same, earlier⟩ := mem_laterFor.mp member
    exact latest newer newerLive same earlier hits

private theorem single_span_at_point (rows : List (Row Key Value))
    (ordered : rows.Pairwise (fun left right => left.valid.hi ≤ right.valid.lo))
    {left right : Row Key Value} {point : Int} (leftIn : left ∈ rows) (rightIn : right ∈ rows)
    (leftPoint : left.valid.mem point) (rightPoint : right.valid.mem point) : left = right := by
  induction rows with
  | nil => simp at leftIn
  | cons first tail ih =>
    obtain ⟨firstBefore, tailOrdered⟩ := List.pairwise_cons.mp ordered
    rcases List.mem_cons.mp leftIn with rfl | leftTail <;>
      rcases List.mem_cons.mp rightIn with rfl | rightTail
    · rfl
    · exact False.elim (Int.not_lt.mpr (Int.le_trans (firstBefore _ rightTail) rightPoint.1) leftPoint.2)
    · exact False.elim (Int.not_lt.mpr (Int.le_trans (firstBefore _ leftTail) leftPoint.1) rightPoint.2)
    · exact ih tailOrdered leftTail rightTail

private theorem origin_of_row {event : Event Key Value} {later : List (Event Key Value)} {row : Row Key Value}
    (member : row ∈ rowsFor event later) :
    row.iid = event.iid ∧ row.coord = event.coord ∧ ∃ valid, event.op = .put row.value valid := by
  cases operation : event.op with
  | delete | erase | eraseBefore => simp [rowsFor, operation] at member
  | put value span =>
    rw [rowsFor, operation] at member
    obtain ⟨⟨valid, ceiling⟩, _, selected⟩ := List.mem_filterMap.mp member
    simp only [Option.ite_none_right_eq_some, Option.some.injEq] at selected
    obtain ⟨_, rfl⟩ := selected
    exact ⟨rfl, rfl, span, rfl⟩

private theorem row_from_live_event [DecidableEq Key] [Ord Key]
    {events : List (Event Key Value)} {row : Row Key Value} (member : row ∈ rows events basis) :
    ∃ event ∈ liveEvents events basis, row ∈ rowsFor event (laterFor events basis event) := by
  unfold rows at member
  obtain ⟨event, live, contributed⟩ := List.mem_flatMap.mp member
  exact ⟨event, List.mem_mergeSort.mp live, contributed⟩

private theorem row_has_winning_origin [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]
    (events : List (Event Key Value)) (basis : Basis) (system point : Int) (row : Row Key Value)
    (member : row ∈ rows events basis) (validPoint : row.valid.mem point) (systemPoint : row.system.mem system)
    (addressable : system < tMax)
    (proper : ∀ event ∈ liveEvents events basis, ∀ value span, event.op = .put value span → span.lo ≤ span.hi)
    (transitive : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ liveEvents events basis → b ∈ liveEvents events basis →
      newestFirst a b → newestFirst b a → a = b) :
    ∃ event ∈ liveEvents events basis,
      winner events basis row.iid system point = some event ∧
      row ∈ rowsFor event (laterFor events basis event) := by
  obtain ⟨event, live, contributed⟩ := row_from_live_event member
  obtain ⟨iid, _, span, operation⟩ := origin_of_row contributed
  have wellFormed := proper event live row.value span operation
  rw [iid]
  exact ⟨event, live,
    (rowAtPoint_iff_winner events basis event system point operation wellFormed live addressable
      transitive total unique).mp ⟨row, contributed, validPoint, systemPoint⟩, contributed⟩

theorem point_unique [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]
    (events : List (Event Key Value)) (basis : Basis) (system point : Int)
    {left right : Row Key Value} (sameIid : left.iid = right.iid)
    (leftIn : left ∈ rows events basis) (rightIn : right ∈ rows events basis)
    (leftValid : left.valid.mem point) (rightValid : right.valid.mem point)
    (leftSystem : left.system.mem system) (rightSystem : right.system.mem system)
    (addressable : system < tMax)
    (proper : ∀ event ∈ liveEvents events basis, ∀ value span, event.op = .put value span → span.lo ≤ span.hi)
    (transitive : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ liveEvents events basis → b ∈ liveEvents events basis →
      newestFirst a b → newestFirst b a → a = b) : left = right := by
  obtain ⟨leftEvent, _, leftWinner, leftRow⟩ := row_has_winning_origin events basis system point left
    leftIn leftValid leftSystem addressable proper transitive total unique
  obtain ⟨rightEvent, _, rightWinner, rightRow⟩ := row_has_winning_origin events basis system point right
    rightIn rightValid rightSystem addressable proper transitive total unique
  rw [sameIid, rightWinner, Option.some.injEq] at leftWinner
  subst rightEvent
  exact single_span_at_point _ ((rowsFor_canonical leftEvent _).imp (fun h => h.1))
    leftRow rightRow leftValid rightValid

theorem point_has_row_iff_winning_put [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]
    (events : List (Event Key Value)) (basis : Basis) (iid : Key) (system point : Int) (value : Value)
    (addressable : system < tMax)
    (proper : ∀ event ∈ liveEvents events basis, ∀ value span, event.op = .put value span → span.lo ≤ span.hi)
    (transitive : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ liveEvents events basis → b ∈ liveEvents events basis →
      newestFirst a b → newestFirst b a → a = b) :
    (∃ row ∈ rows events basis, row.iid = iid ∧ row.value = value ∧
      row.valid.mem point ∧ row.system.mem system) ↔
      ∃ event, winner events basis iid system point = some event ∧ ∃ span, event.op = .put value span := by
  constructor
  · rintro ⟨row, rowIn, sameIid, sameValue, validPoint, systemPoint⟩
    obtain ⟨event, _, result, contributed⟩ := row_has_winning_origin events basis system point row
      rowIn validPoint systemPoint addressable proper transitive total unique
    obtain ⟨_, _, span, operation⟩ := origin_of_row contributed
    rw [sameIid] at result
    rw [sameValue] at operation
    exact ⟨event, result, span, operation⟩
  · rintro ⟨event, result, span, operation⟩
    have inCandidates : event ∈ (liveEvents events basis).filter (eligible iid system point) :=
      List.mem_mergeSort.mp (List.mem_of_head? result)
    obtain ⟨live, qualifier⟩ := List.mem_filter.mp inCandidates
    have sameIid := (eligible_iff.mp qualifier).1
    have resultAtEntity := result
    rw [← sameIid] at resultAtEntity
    obtain ⟨row, contributed, validPoint, systemPoint⟩ :=
      (rowAtPoint_iff_winner events basis event system point operation (proper event live value span operation)
        live addressable transitive total unique).mpr resultAtEntity
    have inRows : row ∈ rows events basis :=
      List.mem_flatMap.mpr ⟨event, List.mem_mergeSort.mpr live, contributed⟩
    obtain ⟨rowIid, _, _, rowOperation⟩ := origin_of_row contributed
    rw [operation, Operation.put.injEq] at rowOperation
    exact ⟨row, inRows, rowIid.trans sameIid, rowOperation.1.symm, validPoint, systemPoint⟩

private theorem eligible_sound [DecidableEq Key] {e : Event Key Value}
    (h : eligible iid system valid e = true) :
    e.iid = iid ∧ e.time ≤ system ∧ ∃ s, e.op.valid = some s ∧ s.mem valid := by
  simpa [eligible, and_assoc, Event.covers_sound] using h

private theorem laterFor_sound [DecidableEq Key] [Ord Key]
    {events : List (Event Key Value)} {e next : Event Key Value} {b : Basis}
    (mem : next ∈ laterFor events b e) :
    next ∈ events ∧ next.iid = e.iid ∧ e.time ≤ next.time ∧ next.time ≤ b.cut := by
  obtain ⟨live, same, after⟩ := mem_laterFor.mp mem
  obtain ⟨present, cut, _⟩ := liveEvents_sound live
  exact ⟨present, same, Event.time_sound after, cut⟩

end RTDB.Core.Temporal
