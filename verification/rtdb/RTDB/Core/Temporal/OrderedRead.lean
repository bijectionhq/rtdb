import RTDB.Core.Temporal.Fold
import RTDB.Core.Temporal.Laws

namespace RTDB.Core.Temporal

variable [Ord Key] [DecidableEq Key]

private theorem step_requires_order {event : Event Key Value}
    {previous : Option (Cursor Key Value)}
    (continued : step basis meets previous event ≠ .error .unsorted) :
    previous.all (fun cursor => orderedAfter event cursor.last) = true := by
  cases checked : previous.all (fun cursor => orderedAfter event cursor.last)
  · simp [step, checked] at continued
  · rfl

private theorem foldFrom_acceptance_is_ordered
    {previous : Option (Cursor Key Value)} {events : List (Event Key Value)}
    {resultRows : List (Row Key Value)}
    (accepted : foldFrom basis meets previous events = .ok resultRows) :
    OrderedFrom (previous.map (·.last)) events := by
  induction events generalizing previous resultRows with
  | nil => trivial
  | cons event rest ih =>
    simp only [foldFrom] at accepted
    cases stepCheck : step basis meets previous event with
    | error refusal => simp [stepCheck] at accepted
    | ok result =>
      obtain ⟨cursor, produced⟩ := result
      have last := step_preserves_last stepCheck
      have ordered := step_requires_order (basis := basis) (meets := meets)
        (previous := previous) (event := event) (by simp [stepCheck])
      cases remaining : foldFrom basis meets (some cursor) rest with
      | error refusal => simp [stepCheck, remaining] at accepted
      | ok later =>
        exact ⟨by simpa [Option.all_map] using ordered, by simpa [last] using ih remaining⟩

theorem fold_unsorted_refuses {events : List (Event Key Value)}
    (outside : ¬ OrderedFrom none events) :
    fold events basis meets win = .error .unsorted := by
  unfold fold
  cases computed : foldFrom basis meets none events with
  | error reason =>
    cases reason with
    | unsorted => rfl
    | erasedSinceBasis => exact False.elim (foldFrom_ne_erasedSinceBasis computed)
  | ok resultRows =>
    exact False.elim (outside (foldFrom_acceptance_is_ordered (previous := none) computed))

omit [DecidableEq Key] in
private theorem orderedAfter_iff {previous event : Event Key Value} :
    orderedAfter event previous = true ↔ compare previous.iid event.iid = .lt ∨
      (compare previous.iid event.iid = .eq ∧ event.earlier previous = true) := by
  cases compared : compare previous.iid event.iid <;> simp [orderedAfter, compared]

omit [DecidableEq Key] in
private theorem orderedAfter_trans [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    {first second third : Event Key Value}
    (firstStep : orderedAfter second first = true) (nextStep : orderedAfter third second = true) :
    orderedAfter third first = true := by
  apply orderedAfter_iff.mpr
  rcases orderedAfter_iff.mp firstStep with smaller | ⟨same, earlier⟩ <;>
    rcases orderedAfter_iff.mp nextStep with later | ⟨sameNext, earlierNext⟩
  · exact Or.inl (Std.TransCmp.lt_trans (cmp := compare) smaller later)
  · exact Or.inl (Std.TransCmp.lt_of_lt_of_eq (cmp := compare) smaller sameNext)
  · exact Or.inl (Std.TransCmp.lt_of_eq_of_lt (cmp := compare) same later)
  · have left := Std.LawfulEqOrd.compare_eq_iff_eq.mp same
    have right := Std.LawfulEqOrd.compare_eq_iff_eq.mp sameNext
    exact Or.inr ⟨Std.LawfulEqOrd.compare_eq_iff_eq.mpr (left.trans right),
      earlier_trans earlierNext earlier⟩

omit [DecidableEq Key] in
theorem orderedFrom_pairwise [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    {events : List (Event Key Value)} :
    OrderedFrom none events ↔ events.Pairwise (fun prior next => orderedAfter next prior = true) := by
  refine ⟨?_, orderedFrom_of_pairwise⟩
  have follow (previous : Option (Event Key Value)) (tail : List (Event Key Value))
      (ordered : OrderedFrom previous tail) :
      tail.Pairwise (fun prior next => orderedAfter next prior = true) ∧
        ∀ event ∈ tail, previous.all (orderedAfter event) = true := by
    induction tail generalizing previous with
    | nil => simp
    | cons current rest ih =>
      obtain ⟨before, after⟩ := ordered
      obtain ⟨restOrdered, forward⟩ := ih (some current) after
      refine ⟨List.pairwise_cons.mpr ⟨forward, restOrdered⟩, ?_⟩
      intro event member
      rcases List.mem_cons.mp member with rfl | inRest
      · exact before
      · cases previous with
        | none => rfl
        | some prior => exact orderedAfter_trans before (forward event inRest)
  exact fun ordered => (follow none events ordered).1

theorem fold_unsorted_pairwise [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    {events : List (Event Key Value)}
    (unsorted : ¬ events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    fold events basis meets win = .error .unsorted :=
  fold_unsorted_refuses (fun ordered => unsorted (orderedFrom_pairwise.mp ordered))

#print axioms orderedFrom_pairwise
#print axioms fold_unsorted_pairwise
#print axioms fold_unsorted_refuses

end RTDB.Core.Temporal
