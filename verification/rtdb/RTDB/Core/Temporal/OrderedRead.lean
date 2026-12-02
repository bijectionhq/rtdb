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

private theorem foldFrom_erase_refusal_has_witness
    {previous : Option (Cursor Key Value)} {events : List (Event Key Value)}
    (refused : foldFrom basis meets previous events = .error .erasedUnderView) :
    Erased events basis meets := by
  induction events generalizing previous with
  | nil => simp [foldFrom] at refused
  | cons event rest ih =>
    simp only [foldFrom] at refused
    cases stepCheck : step basis meets previous event with
    | error reason =>
      simp only [stepCheck, Except.error.injEq] at refused
      subst reason
      have ordered := step_requires_order (basis := basis) (meets := meets)
        (previous := previous) (event := event) (by simp [stepCheck])
      have touched := (step_refuses_erase_iff ordered).mp stepCheck
      rw [erased_iff, List.any_cons]
      simp [touched]
    | ok result =>
      obtain ⟨cursor, produced⟩ := result
      cases remaining : foldFrom basis meets (some cursor) rest with
      | ok later => simp [stepCheck, remaining] at refused
      | error reason =>
        simp only [stepCheck, remaining, Except.error.injEq] at refused
        subst reason
        have smaller := erased_iff.mp (ih remaining)
        rw [erased_iff, List.any_cons]
        simp [smaller]

theorem fold_unsorted_refuses {events : List (Event Key Value)}
    (outside : ¬ OrderedFrom none events) :
    fold events basis meets win = .error .unsorted ∨
      (fold events basis meets win = .error .erasedUnderView ∧ Erased events basis meets) := by
  unfold fold
  cases computed : foldFrom basis meets none events with
  | error reason =>
    cases reason with
    | unsorted => exact Or.inl rfl
    | erasedUnderView => exact Or.inr ⟨rfl, foldFrom_erase_refusal_has_witness computed⟩
  | ok resultRows =>
    exact False.elim (outside (foldFrom_acceptance_is_ordered (previous := none) computed))

theorem fold_unsorted_without_erasure {events : List (Event Key Value)}
    (outside : ¬ OrderedFrom none events) (intact : ¬ Erased events basis meets) :
    fold events basis meets win = .error .unsorted := by
  rcases fold_unsorted_refuses (basis := basis) (meets := meets) (win := win) outside with
    ordering | ⟨_, erased⟩
  · exact ordering
  · exact False.elim (intact erased)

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
    (unsorted : ¬ events.Pairwise (fun prior next => orderedAfter next prior = true))
    (intact : ¬ Erased events basis meets) :
    fold events basis meets win = .error .unsorted :=
  fold_unsorted_without_erasure (fun ordered => unsorted (orderedFrom_pairwise.mp ordered)) intact

#print axioms orderedFrom_pairwise
#print axioms fold_unsorted_pairwise
#print axioms fold_unsorted_refuses
#print axioms fold_unsorted_without_erasure

end RTDB.Core.Temporal
