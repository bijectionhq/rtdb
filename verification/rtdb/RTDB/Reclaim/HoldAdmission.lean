import Std

set_option autoImplicit false

/-!
A checkpoint has no object of its own: it is a root object, and `rank_roots` decides which one goes. The ranking sees
the holds that the newest root carries, and a pin taken after that root was written is in no list that it reads. These
laws say why the pin is safe all the same: collection takes only what lies below the restorable floor, a new hold starts
at or above that floor, and the floor never passes a hold.

* `admit` is `rtdb_reclaim::history::admits_hold`, asked by `Forks::pin_from` and `Forks::update_cursor_pin`.
* `raise` is `ForkHistory::project_floor` and `floor_clamp`, committed by `DatabaseLog::compare_hot_retention` against the
  holds that the writer checked. A raise computed under one writer is computed again under the next.
* `plan` is `rank_roots` with the floor read from a head. A floor read earlier is lower, and plans less.
-/

namespace RTDB.Reclaim.HoldAdmission

/-- Versions of one database's history: the floor in force, where each hold starts, and what collection planned and
deleted. -/
structure State (Holder : Type) where
  floor : Nat
  held : Holder → Option Nat
  planned : Nat → Prop
  deleted : Nat → Prop

variable {Holder : Type} [DecidableEq Holder]

def initial : State Holder := ⟨0, fun _ => none, fun _ => False, fun _ => False⟩

def setHold (state : State Holder) (holder : Holder) (first : Option Nat) : State Holder :=
  { state with held := fun current => if current = holder then first else state.held current }

inductive Step : State Holder → State Holder → Prop where
  | raise (state : State Holder) (floor : Nat) :
      state.floor ≤ floor → (∀ holder first, state.held holder = some first → floor ≤ first) →
      Step state { state with floor := floor }
  | admit (state : State Holder) (holder : Holder) (first : Nat) :
      state.floor ≤ first → Step state (setHold state holder (some first))
  | release (state : State Holder) (holder : Holder) : Step state (setHold state holder none)
  | plan (state : State Holder) (observed version : Nat) :
      observed ≤ state.floor → version < observed →
      Step state { state with planned := fun key => key = version ∨ state.planned key }
  | delete (state : State Holder) (version : Nat) : state.planned version →
      Step state { state with deleted := fun key => key = version ∨ state.deleted key }

inductive Reachable : State Holder → Prop where
  | start : Reachable initial
  | next {state updated : State Holder} : Reachable state → Step state updated → Reachable updated

structure Ordered (state : State Holder) : Prop where
  holds : ∀ holder first, state.held holder = some first → state.floor ≤ first
  plans : ∀ version, state.planned version → version < state.floor
  deletions : ∀ version, state.deleted version → state.planned version

variable {state updated : State Holder}

theorem step_keeps_the_order (step : Step state updated) (ordered : Ordered state) : Ordered updated := by
  obtain ⟨holds, plans, deletions⟩ := ordered
  cases step with
  | raise floor forward clamped =>
    exact ⟨clamped, fun version planned => Nat.lt_of_lt_of_le (plans version planned) forward, deletions⟩
  | admit holder first above =>
    refine ⟨?_, plans, deletions⟩
    intro current start held
    by_cases same : current = holder
    · have started : first = start := by simpa [setHold, same] using held
      subst started
      exact above
    · exact holds current start (by simpa [setHold, same] using held)
  | release holder =>
    refine ⟨?_, plans, deletions⟩
    intro current start held
    by_cases same : current = holder
    · simp [setHold, same] at held
    · exact holds current start (by simpa [setHold, same] using held)
  | plan observed version current below =>
    refine ⟨holds, ?_, fun key deleted => Or.inr (deletions key deleted)⟩
    intro key planned
    rcases planned with same | earlier
    · subst same
      exact Nat.lt_of_lt_of_le below current
    · exact plans key earlier
  | delete version planned =>
    refine ⟨holds, plans, ?_⟩
    intro key deleted
    rcases deleted with same | earlier
    · exact same ▸ planned
    · exact deletions key earlier

theorem reachable_is_ordered (reach : Reachable state) : Ordered state := by
  induction reach with
  | start => exact ⟨by simp [initial], by simp [initial], by simp [initial]⟩
  | next _ step ordered => exact step_keeps_the_order step ordered

/-- No version that a hold covers is deleted, whenever the hold was admitted and whatever the collector had seen. -/
theorem held_history_stands (reach : Reachable state) (holder : Holder) (first version : Nat)
    (held : state.held holder = some first) (covered : first ≤ version) : ¬ state.deleted version := by
  intro deleted
  have ordered := reachable_is_ordered reach
  have below := ordered.plans version (ordered.deletions version deleted)
  exact Nat.not_lt_of_ge (Nat.le_trans (ordered.holds holder first held) covered) below

#print axioms step_keeps_the_order
#print axioms reachable_is_ordered
#print axioms held_history_stands

end RTDB.Reclaim.HoldAdmission
