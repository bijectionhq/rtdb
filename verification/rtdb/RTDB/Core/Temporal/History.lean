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

private theorem batch_in_entries {entries : List (Entry Value)} {batch : Batch Value}
    (present : Entry.batch batch ∈ entries) : batch ∈ batches entries := by
  exact List.mem_filterMap.mpr ⟨.batch batch, present, rfl⟩

private theorem time_le_last {through : List (Batch Value)} {batch last : Batch Value}
    (ordered : through.Pairwise (fun prior next => prior.t_c < next.t_c))
    (present : batch ∈ through) (newest : through.getLast? = some last) : batch.t_c ≤ last.t_c := by
  obtain ⟨earlier, rfl⟩ := List.getLast?_eq_some_iff.mp newest
  rcases List.mem_append.mp present with below | equal
  · exact Int.le_of_lt ((List.pairwise_append.mp ordered).2.2 batch below last (by simp))
  · simpa only [List.mem_singleton.mp equal] using Int.le_refl last.t_c

theorem membership_at_a_raw_cut_is_membership_at_its_batch_time
    {history : List (Entry Value)} (formed : WF history) {index cut : Pos} {batch : Batch Value}
    (present : history[index]? = some (.batch batch)) :
    index < cut ↔ ∃ time, cutTime history cut = some time ∧ batch.t_c ≤ time := by
  let throughCut := batches (history.take cut)
  let laterBatches := batches (history.drop cut)
  have allOrdered : (throughCut ++ laterBatches).Pairwise (fun prior next => prior.t_c < next.t_c) := by
    simpa only [throughCut, laterBatches, batches, ← List.filterMap_append, List.take_append_drop] using formed.1
  constructor
  · intro retained
    have batchIn : batch ∈ throughCut := batch_in_entries <|
      List.mem_iff_getElem?.mpr ⟨index, by rwa [List.getElem?_take_of_lt retained]⟩
    cases newest : throughCut.getLast? with
    | none =>
      have empty := List.getLast?_eq_none_iff.mp newest
      rw [empty] at batchIn
      simp at batchIn
    | some last =>
      refine ⟨last.t_c, ?_, time_le_last (List.pairwise_append.mp allOrdered).1 batchIn newest⟩
      change throughCut.getLast?.map (·.t_c) = some last.t_c
      rw [newest]
      rfl
  · rintro ⟨time, recorded, earlierTime⟩
    by_cases retained : index < cut
    · exact retained
    · have outside := Nat.le_of_not_gt retained
      have batchIn : batch ∈ laterBatches := batch_in_entries <|
        List.mem_iff_getElem?.mpr ⟨index - cut, by
          rw [List.getElem?_drop, Nat.add_sub_of_le outside]
          exact present⟩
      change throughCut.getLast?.map (·.t_c) = some time at recorded
      cases newest : throughCut.getLast? with
      | none => simp [newest] at recorded
      | some last =>
        have lastIn : last ∈ throughCut := List.mem_of_getLast? newest
        have newer := (List.pairwise_append.mp allOrdered).2.2 last lastIn batch batchIn
        simp [newest] at recorded
        rw [← recorded] at earlierTime
        exact False.elim ((Int.not_lt.mpr earlierTime) newer)

theorem cutTime_at_batch {history : List (Entry Value)} {index : Pos} {batch : Batch Value}
    (present : history[index]? = some (.batch batch)) :
    cutTime history (index + 1) = some batch.t_c := by
  simp [cutTime, List.take_add_one, present, batches]

private theorem later_batch_time {history : List (Entry Value)} (formed : WF history)
    {first second : Pos} {a b : Batch Value}
    (left : history[first]? = some (.batch a)) (right : history[second]? = some (.batch b))
    (later : first < second) : a.t_c < b.t_c := by
  apply Int.lt_of_not_ge
  intro beforeOrEqual
  have inside := (membership_at_a_raw_cut_is_membership_at_its_batch_time formed right).mpr
    ⟨a.t_c, cutTime_at_batch left, beforeOrEqual⟩
  exact (Nat.not_lt.mpr (Nat.succ_le_of_lt later)) inside

private theorem same_batch_time {history : List (Entry Value)}
    {index : Pos} {a b : Batch Value}
    (left : history[index]? = some (.batch a)) (right : history[index]? = some (.batch b)) :
    a.t_c = b.t_c := by
  rw [left] at right
  cases right
  rfl

theorem batch_times_compare_like_raw_positions {history : List (Entry Value)} (formed : WF history)
    {first second : Pos} {a b : Batch Value}
    (left : history[first]? = some (.batch a)) (right : history[second]? = some (.batch b)) :
    (first < second ↔ a.t_c < b.t_c) ∧ (first = second ↔ a.t_c = b.t_c) := by
  rcases Nat.lt_trichotomy first second with earlier | same | later
  · have ordered := later_batch_time formed left right earlier
    simp [earlier, Nat.ne_of_lt earlier, ordered, Int.ne_of_lt ordered]
  · subst second
    simp [same_batch_time left right]
  · have ordered := later_batch_time formed right left later
    simp [Nat.not_lt_of_ge (Nat.le_of_lt later), Nat.ne_of_gt later,
      Int.not_lt.mpr (Int.le_of_lt ordered), Int.ne_of_gt ordered]

theorem temporal_coordinates_preserve_raw_order {history : List (Entry Value)} (formed : WF history)
    {first second ordA ordB : Nat} {a b : Batch Value}
    (left : history[first]? = some (.batch a)) (right : history[second]? = some (.batch b)) :
    (first < second ∨ (first = second ∧ ordA < ordB)) ↔
      (a.t_c < b.t_c ∨ (a.t_c = b.t_c ∧ ordA < ordB)) := by
  rw [(batch_times_compare_like_raw_positions formed left right).1,
    (batch_times_compare_like_raw_positions formed left right).2]

theorem a_control_entry_preserves_the_latest_batch_time :
    let release : Entry Unit := .release ⟨none, false⟩
    let first : Entry Unit := .batch ⟨4, [], none, none⟩
    let second : Entry Unit := .batch ⟨9, [], none, none⟩
    let history := [release, first, release, second]
    cutTime history 1 = none ∧ cutTime history 2 = some 4 ∧
      cutTime history 3 = some 4 ∧ cutTime history 4 = some 9 := by
  decide

theorem cutTime_sound {history : List (Entry Value)} {cut : Pos} {time : Time}
    (read : cutTime history cut = some time) :
    ∃ b ∈ batches (history.take cut), b.t_c = time := by
  unfold cutTime at read
  cases h : (batches (history.take cut)).getLast? with
  | none => simp [h] at read
  | some batch =>
    exact ⟨batch, List.mem_of_mem_getLast? h, by simpa [h] using read⟩

private theorem lowerOperation_sound {history : List (Entry Value)} {table : TableRef}
    {pos : Pos} {coord : Coord} {op : Op Value} {i bound : Pos}
    (failed : lowerOperation history table pos coord op = .error (.eraseBoundAfterBatch i bound)) :
    i = pos ∧ i < bound ∧ ∃ scope, op = .erase scope bound := by
  cases op with
  | erase scope requested =>
    by_cases future : requested > pos
    · simp [lowerOperation, future] at failed
      obtain ⟨rfl, rfl⟩ := failed
      exact ⟨rfl, future, scope, rfl⟩
    · simp [lowerOperation, future] at failed
      split at failed <;> contradiction
  | _ => simp [lowerOperation] at failed

private theorem mapM_error_source {α β ε : Type} {xs : List α} {f : α → Except ε β} {e : ε}
    (failure : xs.mapM f = .error e) : ∃ x ∈ xs, f x = .error e := by
  induction xs with
  | nil => contradiction
  | cons x xs ih =>
    rw [List.mapM_cons] at failure
    cases first : f x with
    | error err =>
      rw [first] at failure
      cases failure
      exact ⟨x, by simp, first⟩
    | ok b =>
      cases tail : xs.mapM f with
      | error err =>
        rw [first, tail] at failure
        cases failure
        obtain ⟨y, mem, err⟩ := ih tail
        exact ⟨y, List.mem_cons_of_mem _ mem, err⟩
      | ok bs => rw [first, tail] at failure; contradiction

private theorem flatten_error {α ε : Type} {xs : Except ε (List (List α))} {e : ε}
    (failure : (do let values ← xs; pure values.flatten) = (Except.error e : Except ε (List α))) :
    xs = .error e := by
  cases xs with
  | ok => contradiction
  | error => cases failure; rfl

/-- Refusal must originate at a concrete, future-bounded erase in the
    reported batch, even when projecting a different table. -/
theorem eventsFor_sound {history : List (Entry Value)} {table : TableRef} {pos bound : Pos}
    (failed : eventsFor history table = .error (.eraseBoundAfterBatch pos bound)) :
    pos < bound ∧ ∃ b i scope, (Entry.batch b, i) ∈ history.zipIdx ∧
      pos = i + 1 ∧ Op.erase scope bound ∈ b.ops := by
  unfold eventsFor at failed
  obtain ⟨⟨entry, index⟩, included, bad⟩ := mapM_error_source (flatten_error failed)
  cases entry with
  | batch b =>
    dsimp only at bad
    obtain ⟨⟨op, ordinal⟩, mem, rejected⟩ := mapM_error_source (flatten_error bad)
    obtain ⟨position, future, scope, rfl⟩ := lowerOperation_sound rejected
    exact ⟨future, b, index, scope, included, position, List.fst_mem_of_mem_zipIdx mem⟩
  | _ => contradiction

end RTDB.Core.Temporal
