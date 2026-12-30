import Std

namespace RTDB.Transaction.StatementTime

/- StatementTime::run_step in rust/crates/session/src/statement_time.rs.
A poll records timer readiness and what polling the pinned step would return.
On a tie the step is first polled after work.cancel(), so its result is sampled there.
A finite trace may end before settlement, even after cancellation. -/
inductive Mode where
  | unbounded
  | racing
  | cancelled

def start : Option Bool → Mode
  | none => .unbounded
  | some false => .racing
  | some true => .cancelled

def beforeStep : Mode → Bool → Mode
  | .unbounded, _ => .unbounded
  | .cancelled, _ => .cancelled
  | .racing, timer => if timer then .cancelled else .racing

inductive Outcome (α : Type) where
  | pending (mode : Mode)
  | finished (value : α)
  | afterCancellation (value : α)

def runStep {α : Type} : Mode → List (Bool × Option α) → Outcome α
  | mode, [] => .pending mode
  | mode, (timer, result) :: rest =>
    let next := beforeStep mode timer
    match result with
    | none => runStep next rest
    | some value =>
      match next with
      | .cancelled => .afterCancellation value
      | _ => .finished value

theorem deadline_wins_tie {α : Type} (value : α) (rest : List (Bool × Option α)) :
    runStep .racing ((true, some value) :: rest) = .afterCancellation value := by
  rfl

theorem ready_before_deadline {α : Type} (value : α) (rest : List (Bool × Option α)) :
    runStep .racing ((false, some value) :: rest) = .finished value := by
  rfl

theorem cancellation_waits_for_settlement {α : Type} (rest : List (Bool × Option α)) :
    runStep .racing ((true, none) :: rest) = runStep (start (some true)) rest := by
  rfl

/-- Neither a pending poll nor another ready timer can undo a cancellation.
Without a deadline even a ready timer is irrelevant. -/
theorem wait_preserves_mode {α : Type} (mode : Mode) (fixed : mode ≠ .racing)
    (ticks : List Bool) (rest : List (Bool × Option α)) :
    runStep mode (ticks.map (fun tick => (tick, none)) ++ rest) = runStep mode rest := by
  induction ticks with
  | nil => rfl
  | cons tick ticks ih =>
    have same : beforeStep mode tick = mode := by
      cases mode with
      | racing => exact False.elim (fixed rfl)
      | unbounded => rfl
      | cancelled => rfl
    simp only [List.map_cons, List.cons_append, runStep, same, ih]

theorem settlement_keeps_first_result {α : Type} (ticks : List Bool) (timer : Bool)
    (value : α) (rest : List (Bool × Option α)) :
    let polls := ticks.map (fun tick => (tick, (none : Option α))) ++ ((timer, some value) :: rest)
    runStep (start (some true)) polls = .afterCancellation value ∧
    runStep (start none) polls = .finished value := by
  dsimp only [start]
  rw [wait_preserves_mode .cancelled (by intro h; cases h), wait_preserves_mode .unbounded (by intro h; cases h)]
  constructor <;> rfl

#print axioms deadline_wins_tie
#print axioms ready_before_deadline
#print axioms cancellation_waits_for_settlement
#print axioms wait_preserves_mode
#print axioms settlement_keeps_first_result

end RTDB.Transaction.StatementTime
