import RTDB.Core.Temporal.Ceiling
import RTDB.Repr.Temporal.Coverage

namespace RTDB.Repr.Temporal

open RTDB.Core.Temporal
open RTDB.Core (Span tMax)

def clipUncovered (point : Int) (cell overwrite : Span) : Span :=
  if overwrite.hi ≤ point then ⟨max overwrite.hi cell.lo, cell.hi⟩
  else ⟨cell.lo, min overwrite.lo cell.hi⟩

theorem contains_target {point : Int} {cell span : Span}
    (contains : cell.mem point) (miss : ¬ span.mem point) :
    (clipUncovered point cell span).mem point := by
  by_cases left : span.hi ≤ point
  · rw [clipUncovered, ite_eq_left left]
    exact ⟨Int.max_le.mpr ⟨left, contains.1⟩, contains.2⟩
  · rw [clipUncovered, ite_eq_right left]
    have right : point < span.lo := Int.not_le.mp (fun lower => miss ⟨lower, Int.not_le.mp left⟩)
    exact ⟨contains.1, Int.lt_min.mpr ⟨right, contains.2⟩⟩

theorem clips_to_uncovered_side {point candidate : Int} {cell span : Span}
    (retained : (clipUncovered point cell span).mem candidate) :
    cell.mem candidate ∧ ¬ span.mem candidate := by
  by_cases left : span.hi ≤ point
  · rw [clipUncovered, ite_eq_left left] at retained
    have starts := Int.max_le.mp retained.1
    exact ⟨⟨starts.2, retained.2⟩, fun overlaps => Int.not_lt.mpr starts.1 overlaps.2⟩
  · rw [clipUncovered, ite_eq_right left] at retained
    have ends := Int.lt_min.mp retained.2
    exact ⟨⟨retained.1, ends.2⟩, fun overlaps => Int.not_le.mpr ends.1 overlaps.1⟩

theorem point_cell_simulates_ceiling {point candidate : Int} {cell span : Span}
    (ceiling : Ceiling) (time : Int)
    (openCell : ∀ t, cell.mem t → ceiling t = tMax)
    (retained : (clipUncovered point cell span).mem candidate) :
    overwrite ceiling span time candidate = tMax := by
  obtain ⟨original, outside⟩ := clips_to_uncovered_side retained
  rw [overwrite_disjoint outside, openCell _ original]

theorem first_eligible_cover_is_point_winner [DecidableEq Key] [Ord Key]
    (events : List (Event Key Value)) (basis : Basis) (iid : Key) (system valid : Int)
    (ordered : (liveEvents events basis).Pairwise (fun left right => newestFirst left right = true)) :
    winner events basis iid system valid = (liveEvents events basis).find? (fun event =>
      event.iid == iid && event.time ≤ system && event.covers valid) := by
  let eligible (event : Event Key Value) := event.iid == iid && event.time ≤ system && event.covers valid
  change (((liveEvents events basis).filter eligible).mergeSort newestFirst).head? = _
  rw [List.mergeSort_of_pairwise (ordered.filter eligible), List.head?_filter]

/-- A point seek may stop at the first covering operation of the admitted
    history. A covering delete terminates the search without supplying a put. -/
theorem first_admitted_cover_iff [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key]
    {live : List (Event Key Value)}
    (ordered : live.Pairwise (fun prior next => orderedAfter next prior = true))
    (e : Event Key Value) (v : Int) :
    live.find? (fun candidate => candidate.iid == e.iid && candidate.covers v) = some e ↔
      e ∈ live ∧ e.covers v = true ∧
        covered ((live.filter fun later => later.iid == e.iid && e.earlier later).filterMap
          (·.op.valid)) v = false := by
  rw [covered_by_operations, List.any_eq_false]
  constructor
  · intro found
    obtain ⟨hit, before, after, rfl, missed⟩ := List.find?_eq_some_iff_append.mp found
    refine ⟨by simp, by simpa using hit, ?_⟩
    intro later member
    obtain ⟨present, selected⟩ := List.mem_filter.mp member
    obtain ⟨same, newer⟩ := Bool.and_eq_true_iff.mp selected
    simp only [List.mem_append, List.mem_cons] at present
    rcases present with prior | equal | tail
    · have miss := missed later prior
      simpa [beq_iff_eq.mp same] using miss
    · subst later
      simp [Event.earlier] at newer
    · have back := (List.pairwise_cons.mp (List.pairwise_append.mp ordered).2.1).1 later tail
      have cmp := Std.LawfulEqOrd.compare_eq_iff_eq.mpr (beq_iff_eq.mp same).symm
      have older : later.earlier e = true := by simpa [orderedAfter, cmp] using back
      have impossible := earlier_trans newer older
      simp [Event.earlier] at impossible
  · rintro ⟨member, hit, clear⟩
    obtain ⟨before, after, rfl⟩ := List.append_of_mem member
    apply List.find?_eq_some_iff_append.mpr
    refine ⟨by simp [hit], before, after, rfl, ?_⟩
    intro prior present
    by_cases same : prior.iid = e.iid
    · have order := (List.pairwise_append.mp ordered).2.2 prior present e (by simp)
      have cmp := Std.LawfulEqOrd.compare_eq_iff_eq.mpr same
      have earlier : e.earlier prior = true := by simpa [orderedAfter, cmp] using order
      have miss := clear prior (List.mem_filter.mpr ⟨by simp [present], by simp [same, earlier]⟩)
      simp [miss]
    · simp [same]

theorem completed_point_first_cover [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.TransOrd Key]
    {events : List (Event Key Value)} {b : Basis} {w : Window}
    {ready : Except ReadFailure Unit} {out : List (Row Key Value)}
    (done : completeRead ready (fold events b w) = .ok out)
    (proper : ∀ e ∈ events, ∀ value span, e.op = .put value span → span.lo ≤ span.hi)
    {v s : Int} (valid : w.valid.mem v) (system : w.system.mem s)
    (cap : b.cap = s + 1) (finite : s < tMax)
    (iid : Key) (coord : RTDB.Core.Coord) (value : Value) :
    (∃ r ∈ out, r.iid = iid ∧ r.coord = coord ∧ r.value = value ∧
      r.valid.mem v ∧ r.system.mem s) ↔
    ∃ e, (liveAdmitted events b).find? (fun candidate => candidate.iid == iid && candidate.covers v) =
      some e ∧ e.coord = coord ∧ ∃ span, e.op = .put value span := by
  have ordered := (completeRead_fold_iff.mp done).2.1
  have liveOrder' : (liveAdmitted events b).Pairwise (fun prior next => orderedAfter next prior = true) := by
    unfold liveAdmitted
    exact (ordered.filter _).filter _
  rw [completed_point_iff done proper valid system cap finite]
  constructor
  · rintro ⟨e, live, key, position, span, op, inside, _, clear⟩
    refine ⟨e, ?_, position, span, op⟩
    rw [← key, first_admitted_cover_iff liveOrder']
    exact ⟨live, (Event.covers_sound e v).mpr ⟨span, by simp [op, Operation.valid], inside⟩, clear⟩
  · rintro ⟨e, found, position, span, op⟩
    have key : e.iid = iid := by
      have hit := (List.find?_eq_some_iff_append.mp found).1
      exact beq_iff_eq.mp (Bool.and_eq_true_iff.mp hit).1
    rw [← key, first_admitted_cover_iff liveOrder'] at found
    obtain ⟨live, hit, clear⟩ := found
    have bound := (liveAdmitted_sound live).2.2.2
    exact ⟨e, live, key, position, span, op, by simpa [Event.covers, op, Operation.valid] using hit,
      by omega, clear⟩

end RTDB.Repr.Temporal
