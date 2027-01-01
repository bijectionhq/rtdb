import RTDB.Reclaim.HoldAdmission
import RTDB.Writer.FloorRaise

set_option autoImplicit false

/-!
# A raise of the history floor destroys no version that a hold covers

`RTDB.Reclaim.HoldAdmission` lets the floor rise only to where no hold starts below it. Here that premise is what the code
computes. The raise ends at `Writer.FloorRaise.target` under the lowest hold, and `Clamps` says of that hold what
`rtdb_history::history_pin::policy::first_to_hold` ensures: it is one of the holds, and no other starts earlier.

Premise: the writer clamps against every live hold of its head, pins, scoped holds, pinned cuts and fork births
(`rtdb_writer` `floor_clamp_with_pin`). That reading is outside these laws.
-/

namespace RTDB.System.Assumptions.HeldVersions

open Reclaim.HoldAdmission (State Step Reachable Ordered setHold)

variable {Holder : Type} [DecidableEq Holder]

/-- The hold that keeps the oldest history. -/
structure Oldest (state : State Holder) (first : Nat) : Prop where
  held : ∃ holder, state.held holder = some first
  least : ∀ holder start, state.held holder = some start → first ≤ start

/-- What a raise is clamped to: the oldest hold, or nothing where there is no hold. -/
inductive Clamps (state : State Holder) : Option Nat → Prop where
  | free (none_held : ∀ holder, state.held holder = none) : Clamps state none
  | oldest {first : Nat} (oldest : Oldest state first) : Clamps state (some first)

/-- The floor after a raise to `requested` under `clamp`. -/
def raise (state : State Holder) (requested : Nat) (clamp : Option Nat) : State Holder :=
  { state with floor := Writer.FloorRaise.target requested clamp }

omit [DecidableEq Holder] in
theorem target_spares_every_hold {state : State Holder} {clamp : Option Nat} (clamps : Clamps state clamp)
    (requested : Nat) {holder : Holder} {first : Nat} (held : state.held holder = some first) :
    Writer.FloorRaise.target requested clamp ≤ first := by
  cases clamps with
  | free none_held => simp [none_held holder] at held
  | @oldest start oldest =>
    exact Nat.le_trans (Nat.min_le_right requested start) (oldest.least holder first held)

theorem clamped_raise_is_admitted {state : State Holder} {clamp : Option Nat} (clamps : Clamps state clamp)
    {requested : Nat} (forward : state.floor ≤ Writer.FloorRaise.target requested clamp) :
    Step state (raise state requested clamp) :=
  Step.raise state _ forward (fun _ _ held => target_spares_every_hold clamps requested held)

/-- A hold that takes the place of one under its name and starts no earlier (`policy::goes_on`) is admitted, although the
floor can have risen to where the old one started. -/
theorem a_hold_that_goes_on_is_admitted {state : State Holder} (reach : Reachable state) {holder : Holder}
    {old new : Nat} (held : state.held holder = some old) (later : old ≤ new) :
    Step state (setHold state holder (some new)) :=
  Step.admit state holder new
    (Nat.le_trans ((Reclaim.HoldAdmission.reachable_is_ordered reach).holds holder old held) later)

/-- What raises, holds and collection do after a state. -/
inductive Run (state : State Holder) : State Holder → Prop where
  | here : Run state state
  | next {before after : State Holder} : Run state before → Step before after → Run state after

theorem run_is_reachable {state later : State Holder} (reach : Reachable state) (run : Run state later) :
    Reachable later := by
  induction run with
  | here => exact reach
  | next _ step before => exact Reachable.next before step

/-- **After a clamped raise, and whatever collection does later, a version that an active hold covers is not destroyed.** -/
theorem held_stays {state later : State Holder} (reach : Reachable state) {clamp : Option Nat}
    (clamps : Clamps state clamp) {requested : Nat}
    (forward : state.floor ≤ Writer.FloorRaise.target requested clamp)
    (run : Run (raise state requested clamp) later)
    {holder : Holder} {first version : Nat} (held : later.held holder = some first) (covered : first ≤ version) :
    ¬ later.deleted version :=
  Reclaim.HoldAdmission.held_history_stands
    (run_is_reachable (Reachable.next reach (clamped_raise_is_admitted clamps forward)) run)
    holder first version held covered

/-- **Control: a raise clamped to a hold that is not the oldest** passes the start of another. -/
theorem a_raise_to_a_later_hold_passes_the_oldest :
    ¬ Ordered (raise (⟨0, fun holder => some (cond holder 5 3), fun _ => False, fun _ => False⟩ : State Bool) 9 (some 5)) := by
  intro ordered
  have below : 5 ≤ 3 := ordered.holds false 3 rfl
  exact absurd below (by decide)

#print axioms held_stays
#print axioms a_hold_that_goes_on_is_admitted

end RTDB.System.Assumptions.HeldVersions
