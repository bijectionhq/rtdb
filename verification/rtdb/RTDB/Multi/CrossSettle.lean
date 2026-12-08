import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6 (§6.3 steps 1 to 6, §6.6, V5, V9, O-M2): every exit after a cross-shard grant settles its slot.

The exits of `ShardWriter::cross_attempt` once `grant_slot` answered, and the `Settle`s each submits:
(a) every exit that names a slot submits a `Settle` of it: `Refused` on each exit before a decision (`take_granted`
fails, `check_grant` fails, the grant carries no terminal), through `refuse_granted`, and the decision's own on every
exit after it (`every_exit_naming_a_slot_settles_it`, `an_exit_before_the_decision_settles_refused_once`), so a live
coordinator never leaves a participant's `Slot` held until a fence or a reseat;
(b) `refuse_granted` never runs on the decision's path: the first `Settle` of a decided exit is the decision's, and the
only second one is the refused retry of a committed `Settle` home refused definitely, which landed nothing
(`a_decided_exit_settles_its_decision_first`, `a_decided_exit_settles_twice_only_after_a_definite_refusal`); and home
admits no `Settle` of a decided slot (`RTDB.Multi.SlotLedger.no_settle_is_admitted_once_decided`), so a slot is never
settled twice;
(c) a refused `Settle` that does not land is reported (a warning), and when its outcome is unknown, or home appended
nothing, the writer is left uncertain so its next request catches up; a definite refusal landed nothing, so there is
nothing to catch up; home's installed end (O-M2) stays the backstop (`an_unlanded_refused_settle_is_reported`);
(d) the returned error is the cause, not the settle's (`the_cause_is_returned`);
(e) the exits that name no slot (`grant_slot` itself fails, an empty grant list) submit nothing
(`an_exit_naming_no_slot_settles_nothing`).
Also on record: `Home appended no Settle`, a failed `reopen_lost` and a failed `slot_end` return after the decision's
`Settle` was submitted, so they rest on O-M2 alone, as the task states; the model counts that `Settle`.

Production correspondence (`shells/shard-cross-settle.json`):
- `rust/crates/writer/src/multi/shard/writer/cross.rs`: `ShardWriter::{cross_attempt, refuse_granted}`.
-/

namespace RTDB.Multi.CrossSettle

inductive Outcome where
  | committed
  | refused
  deriving DecidableEq

/-- What home answered a submitted `Settle`: it landed (`Ok(Some)`), home appended nothing (`Ok(None)`), a definite
refusal (`is_definite`), or an unknown outcome. -/
inductive Answer where
  | landed
  | appendedNone
  | definite
  | unknown
  deriving DecidableEq

/-- The ways out of `cross_attempt` from `grant_slot` on. -/
inductive Exit where
  /-- `grant_slot(..).await?` failed: no slot. -/
  | grantFails
  /-- `take_granted` failed. -/
  | takeFails
  /-- The grant list is empty: no slot. -/
  | noGrant
  /-- `check_grant` failed. -/
  | checkFails
  /-- The grant carries no terminal. -/
  | noTerminal
  /-- `decide_cross` ran; `committing` is the decision (`Writes` with `slot_durable` answered), `answer` home's answer
  to its `Settle`. -/
  | decided (committing : Bool) (answer : Answer)
  deriving DecidableEq

def namesSlot : Exit → Bool
  | .grantFails => false
  | .noGrant => false
  | _ => true

def beforeDecision : Exit → Bool
  | .takeFails => true
  | .checkFails => true
  | .noTerminal => true
  | _ => false

/-- The `Settle`s each exit submits, in order. -/
def settles : Exit → List Outcome
  | .grantFails => []
  | .noGrant => []
  | .takeFails => [.refused]
  | .checkFails => [.refused]
  | .noTerminal => [.refused]
  | .decided true .definite => [.committed, .refused]
  | .decided true _ => [.committed]
  | .decided false _ => [.refused]

/-- (a) Every exit that names a slot submits a `Settle` of it. -/
theorem every_exit_naming_a_slot_settles_it (e : Exit) (named : namesSlot e = true) : settles e ≠ [] := by
  cases e with
  | grantFails => cases named
  | noGrant => cases named
  | takeFails => decide
  | checkFails => decide
  | noTerminal => decide
  | decided committing answer =>
    cases committing <;> cases answer <;> decide

/-- (a) An exit before the decision settles its slot refused, once. -/
theorem an_exit_before_the_decision_settles_refused_once (e : Exit) (early : beforeDecision e = true) :
    settles e = [.refused] := by
  cases e with
  | takeFails => rfl
  | checkFails => rfl
  | noTerminal => rfl
  | grantFails => cases early
  | noGrant => cases early
  | decided _ _ => cases early

/-- (b) A decided exit's first `Settle` is the decision's: `refuse_granted` never runs on that path. -/
theorem a_decided_exit_settles_its_decision_first (committing : Bool) (answer : Answer) :
    (settles (.decided committing answer)).head? = some (if committing then .committed else .refused) := by
  cases committing <;> cases answer <;> rfl

/-- (b) A decided exit submits a second `Settle` only after home refused its committed one definitely, which landed
nothing, and that second one is refused. -/
theorem a_decided_exit_settles_twice_only_after_a_definite_refusal (committing : Bool) (answer : Answer)
    (twice : 1 < (settles (.decided committing answer)).length) :
    committing = true ∧ answer = .definite ∧ settles (.decided committing answer) = [.committed, .refused] := by
  cases committing <;> cases answer <;> first | exact ⟨rfl, rfl, rfl⟩ | exact absurd twice (by decide)

/-- (e) An exit that names no slot submits nothing. -/
theorem an_exit_naming_no_slot_settles_nothing (e : Exit) (unnamed : namesSlot e = false) : settles e = [] := by
  cases e with
  | grantFails => rfl
  | noGrant => rfl
  | takeFails => cases unnamed
  | checkFails => cases unnamed
  | noTerminal => cases unnamed
  | decided _ _ => cases unnamed

/-- `refuse_granted`'s handling of home's answer: whether it warns, and whether it leaves the writer uncertain. -/
def report : Answer → Bool × Bool
  | .landed => (false, false)
  | .appendedNone => (true, true)
  | .definite => (true, false)
  | .unknown => (true, true)

/-- (c) A refused `Settle` that did not land is warned of, and leaves the writer uncertain unless home refused it
definitely (nothing landed, nothing to catch up). -/
theorem an_unlanded_refused_settle_is_reported (answer : Answer) (unlanded : answer ≠ .landed) :
    (report answer).1 = true ∧ ((report answer).2 = true ↔ answer ≠ .definite) := by
  cases answer with
  | landed => exact absurd rfl unlanded
  | appendedNone => exact ⟨rfl, by decide⟩
  | definite => exact ⟨rfl, by decide⟩
  | unknown => exact ⟨rfl, by decide⟩

/-- `refuse_granted(granted, transaction, cause)`: whatever home answers, it returns `cause`. -/
def refuseGranted {ε : Type} (cause : ε) (answer : Answer) : ε := cause

/-- (d) The returned error is the cause, not the settle's. -/
theorem the_cause_is_returned {ε : Type} (cause : ε) (answer : Answer) : refuseGranted cause answer = cause := rfl

/-! ## Controls -/

namespace Controls

/-- Mutation: one pre-decision exit returns without settling (`take_granted(..)?`, `check_grant(..)?` or the
missing-terminal fault). -/
def settlesSkippingAnExit (skipped : Exit) (e : Exit) : List Outcome := if e = skipped then [] else settles e

theorem an_unsettled_exit_leaves_its_slot_held :
    settlesSkippingAnExit .takeFails .takeFails = [] ∧ settlesSkippingAnExit .checkFails .checkFails = [] ∧
      settlesSkippingAnExit .noTerminal .noTerminal = [] ∧ namesSlot .takeFails = true ∧
      namesSlot .checkFails = true ∧ namesSlot .noTerminal = true := by
  decide

/-- Mutation: the abandoned slot's `Settle` sent `Committed`: a slot nothing was decided for would commit. -/
def settlesCommitted : Exit → List Outcome
  | .takeFails => [.committed]
  | e => settles e

theorem settling_an_abandoned_slot_committed_breaks_the_refusal :
    settlesCommitted .takeFails ≠ [.refused] ∧ settles .takeFails = [.refused] := by
  decide

/-- Mutation: the helper's own error returned in place of the cause. -/
def refuseGrantedReturningItsOwn (cause own : Nat) (answer : Answer) : Nat := own

theorem returning_the_helper_s_error_loses_the_cause :
    refuseGrantedReturningItsOwn 1 2 .definite ≠ 1 ∧ refuseGranted 1 .definite = 1 := by
  decide

/-- Mutation: an unlanded refused `Settle` swallowed: no warning, the writer not left uncertain. -/
def reportSwallowing (answer : Answer) : Bool × Bool := (false, false)

theorem swallowing_an_unknown_settle_never_catches_up :
    reportSwallowing .unknown = (false, false) ∧ report .unknown = (true, true) := by
  decide

end Controls

end RTDB.Multi.CrossSettle
