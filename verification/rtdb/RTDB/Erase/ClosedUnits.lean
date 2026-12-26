import Std

/-!
# RTDB.Erase.ClosedUnits

Nothing lands under a closed unit (`spec/erasure.allium` `ErasedUnitsStayClosed`). `typed/src/erase/open_units.rs` judges the
units of every put, removal, sample and bound row, and the link area `open_units` binds its rule to `barred`.

`nothing_lands_under_a_closed_unit`: where a record closes a unit, neither that record nor a later one carries it. Premises:
each applied record was admitted at its own position, and what a record closes stays known at every later position (`keeps`).
The erase ledger of the family gives the second, also after a restore in place, until a closure is retired. After that a
deployment mints no unit twice, and an existing unit is admitted only through its live binding.
-/

namespace RTDB.Erase.ClosedUnits

/-- Without a covering negative filter only the runs can settle the question. -/
def needsLookup (retired : Nat) (runs : Option (Nat × Bool)) : Prop :=
  match runs with
  | none => True
  | some (through, admits) => through < retired ∨ admits = true

/-- Replacing one prefix with another must preserve the answer at every retirement. -/
def sameCoverage (left right : Nat) : Prop :=
  ∀ retired admits, needsLookup retired (some (left, admits)) ↔ needsLookup retired (some (right, admits))

theorem coverage_iff (left right : Nat) : sameCoverage left right ↔ left = right := by
  constructor
  · intro same
    have a := same left false
    have b := same right false
    simp [needsLookup] at a b
    omega
  · rintro rfl
    exact fun _ _ => Iff.rfl

structure Probe where
  retired : Nat
  runs : Option (Nat × Bool)

/-- If the mask answers open, every issuer has a covering run with a negative filter.
No other issuer can make up for a missing or stale run. -/
theorem skipped_iff (probes : List Probe) :
    (¬ ∃ p ∈ probes, needsLookup p.retired p.runs) ↔
      ∀ p ∈ probes, ∃ through, p.runs = some (through, false) ∧ p.retired ≤ through := by
  constructor
  · intro skip p mem
    have no : ¬ needsLookup p.retired p.runs := fun ask => skip ⟨p, mem, ask⟩
    cases h : p.runs with
    | none => simp [h, needsLookup] at no
    | some pair =>
      obtain ⟨through, admits⟩ := pair
      cases admits <;> simp [h, needsLookup] at no
      exact ⟨through, rfl, no⟩
  · rintro each ⟨p, mem, ask⟩
    obtain ⟨through, covered, le⟩ := each p mem
    simp [covered, needsLookup, Nat.not_lt.mpr le] at ask

#print axioms coverage_iff
#print axioms skipped_iff

/-- `closing`: the record itself closes the unit. `closed`: a record before it did. -/
def barred (closing closed : Bool) : Bool := closing || closed

structure Record (U : Type) where
  closes : List U
  carries : List U

variable {U : Type} [DecidableEq U]

def admitted (known : U → Bool) (r : Record U) : Bool :=
  r.carries.all fun u => !barred (decide (u ∈ r.closes)) (known u)

/-- The applied records of a log, with the units known to be closed before and after them. -/
inductive Runs : (U → Bool) → List (Record U) → (U → Bool) → Prop
  | nil {known : U → Bool} : Runs known [] known
  | cons {known next last : U → Bool} {r : Record U} {rest : List (Record U)}
      (ok : admitted known r = true) (keeps : ∀ u, known u = true ∨ u ∈ r.closes → next u = true)
      (tail : Runs next rest last) : Runs known (r :: rest) last

theorem admitted_open {known : U → Bool} {r : Record U} (ok : admitted known r = true) {u : U} (carries : u ∈ r.carries) :
    u ∉ r.closes ∧ known u = false := by
  have each := List.all_eq_true.mp ok u carries
  simpa [barred] using each

theorem known_stays_out {known last : U → Bool} {log : List (Record U)} (run : Runs known log last) :
    ∀ u, known u = true → ∀ r ∈ log, u ∉ r.carries := by
  induction run with
  | nil => intro u _ r mem; cases mem
  | cons ok keeps tail ih =>
    intro u closed q mem carries
    cases List.mem_cons.mp mem with
    | inl here =>
      rw [here] at carries
      have opened := (admitted_open ok carries).2
      rw [closed] at opened
      exact Bool.noConfusion opened
    | inr later => exact ih u (keeps u (Or.inl closed)) q later carries

/-- **Nothing lands under a closed unit.** -/
theorem nothing_lands_under_a_closed_unit (before : List (Record U)) (c : Record U) (after : List (Record U))
    (last : U → Bool) (u : U) (closes : u ∈ c.closes) :
    ∀ known, Runs known (before ++ c :: after) last → u ∉ c.carries ∧ ∀ r ∈ after, u ∉ r.carries := by
  induction before with
  | nil =>
    intro known run
    rw [List.nil_append] at run
    cases run with
    | cons ok keeps tail =>
      exact ⟨fun carries => (admitted_open ok carries).1 closes, known_stays_out tail u (keeps u (Or.inr closes))⟩
  | cons b rest ih =>
    intro known run
    rw [List.cons_append] at run
    cases run with
    | cons ok keeps tail => exact ih _ tail

/-- The judge holds back only what it knows: a closure that no ledger holds any more admits its unit. -/
theorem a_forgotten_closure_admits : admitted (fun _ => false) (⟨[], [1]⟩ : Record Nat) = true := by decide

#print axioms nothing_lands_under_a_closed_unit

end RTDB.Erase.ClosedUnits
