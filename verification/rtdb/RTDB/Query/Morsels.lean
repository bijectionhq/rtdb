import Std

/-!
The error slot in `WorkerGroup` is locked while a worker signals abort and chooses the next slot.
The order here is the order of those critical sections.
Which morsels run before the abort, and which of them report errors, are scheduler obligations.
-/

namespace RTDB.Query.Morsels

variable {E : Type}

def primary (aborted cancelled : Bool) : Bool := !aborted || !cancelled

/-- An indexed error fills a vacant slot even after a fallback.
An initialization error competes at index zero only if it is a primary cause. -/
def winner (aborted cancelled : Bool) (index : Option Nat) (error : E)
    (previous : Option (Nat × E)) : Option (Nat × E) :=
  if primary aborted cancelled then
    let rank := index.getD 0
    match previous with
    | none => some (rank, error)
    | some best => if rank < best.1 then some (rank, error) else previous
  else
    match previous with
    | some best => some best
    | none => index.map fun i => (i, error)

theorem cancellation_keeps_cause (index : Option Nat) (error : E) (best : Nat × E) :
    winner true true index error (some best) = some best := by
  simp [winner, primary]

theorem tie_keeps_payload (index : Nat) (first next : E) :
    winner true false (some index) next (some (index, first)) = some (index, first) := by
  simp [winner, primary]

/-- Once a cause is recorded, all further indexed reports observe the abort. -/
def publish (slot : Option (Nat × E)) (report : Bool × Nat × E) : Option (Nat × E) :=
  winner true report.1 (some report.2.1) report.2.2 slot

/-- Once all workers have joined, only a group without an error may fall back. -/
def useFallback (failure : Option (Nat × E)) (requested : Bool) : Except E Bool :=
  match failure with
  | some best => .error best.2
  | none => .ok requested

private theorem publish_step (first candidate : Nat × E) (cancelled : Bool) :
    ∃ next, publish (some first) (cancelled, candidate) = some next ∧
      (next = first ∨ (cancelled = false ∧ next = candidate)) ∧
      next.1 ≤ first.1 ∧ (cancelled = false → next.1 ≤ candidate.1) := by
  cases cancelled with
  | true => exact ⟨first, cancellation_keeps_cause (some candidate.1) candidate.2 first,
      .inl rfl, Nat.le_refl _, by simp⟩
  | false =>
    by_cases earlier : candidate.1 < first.1
    · exact ⟨candidate, by simp [publish, winner, primary, earlier], .inr ⟨rfl, rfl⟩,
        Nat.le_of_lt earlier, fun _ => Nat.le_refl _⟩
    · exact ⟨first, by simp [publish, winner, primary, earlier], .inl rfl, Nat.le_refl _,
        fun _ => Nat.le_of_not_gt earlier⟩

/-- The result carries an actual error at the least reported primary index, in any arrival order. -/
theorem reported_minimum (first : Nat × E) (reports : List (Bool × Nat × E)) :
    ∃ best, reports.foldl publish (some first) = some best ∧
      (best = first ∨ (false, best) ∈ reports) ∧ best.1 ≤ first.1 ∧
      ∀ pair, (false, pair) ∈ reports → best.1 ≤ pair.1 := by
  induction reports generalizing first with
  | nil => exact ⟨first, rfl, .inl rfl, Nat.le_refl _, by simp⟩
  | cons report rest ih =>
    obtain ⟨cancelled, candidate⟩ := report
    obtain ⟨next, step, origin, before, bound⟩ := publish_step first candidate cancelled
    obtain ⟨best, found, source, earlier, least⟩ := ih next
    refine ⟨best, by rw [List.foldl_cons, step, found], ?_, Nat.le_trans earlier before, ?_⟩
    · rcases source with rfl | member
      · rcases origin with same | ⟨rfl, rfl⟩
        · exact .inl same
        · exact .inr List.mem_cons_self
      · exact .inr (List.mem_cons_of_mem _ member)
    · intro pair member
      rcases List.mem_cons.mp member with equal | later
      · obtain ⟨flag, same⟩ := Prod.mk.inj equal
        rw [same]
        exact Nat.le_trans earlier (bound flag.symm)
      · exact least pair later

/-- The caller receives the least reported primary cause even if a worker requested fallback. -/
theorem returns_reported_minimum (first : Nat × E) (reports : List (Bool × Nat × E)) (requested : Bool) :
    ∃ best : Nat × E, useFallback (reports.foldl publish (some first)) requested = .error best.2 ∧
      (best = first ∨ (false, best) ∈ reports) ∧ best.1 ≤ first.1 ∧
      ∀ pair, (false, pair) ∈ reports → best.1 ≤ pair.1 := by
  obtain ⟨best, slot, least⟩ := reported_minimum first reports
  exact ⟨best, by simp only [slot, useFallback], least⟩

#print axioms cancellation_keeps_cause
#print axioms tie_keeps_payload
#print axioms reported_minimum
#print axioms returns_reported_minimum

end RTDB.Query.Morsels
