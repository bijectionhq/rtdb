set_option autoImplicit false

/-!
# When the writer sends a group behind others

`writer/src/pipeline/writer/submission/burst_step.rs` decides when a burst sends its next group and what follows a group
that failed. These are the same rules. Link area `burst_step` binds them to the contracts that Verus area `burst_step`
checks, and `Writer.Session.step` takes its answers from here. Lean was not run on this file.
-/

namespace RTDB.Writer.BurstStep

/-- Whether a burst that holds an authority can send now. A refused claim drains, a full seat is busy. -/
inductive SendGate where
  | opened | busy | drain
  deriving Repr, DecidableEq

/-- How a group in flight ended, from the first one that failed on. -/
inductive Ended where
  /-- No member of the log holds any of it, and its frames can be sent again. -/
  | absent
  /-- No member holds any of it, and only a new decision can land. -/
  | spent
  /-- It landed, or a member may hold it. -/
  | mayHold
  deriving Repr, DecidableEq

/-- `gate` is absent before the burst holds an authority. A `depth` of zero sets no bound. `held` says that nothing may be
sent behind the newest group in flight. -/
def maySend (gate : Option SendGate) (inFlight depth : Nat) (held : Bool) : Bool :=
  (match gate with
    | some .busy | some .drain => false
    | _ => true) && (depth == 0 || decide (inFlight < depth)) && !held

def Ended.held : Ended → Bool
  | .mayHold => true
  | .absent | .spent => false

/-- No member of the log holds any of these groups. -/
def holdsNone (ends : List Ended) : Bool := ends.all fun e => !e.held

def everyAbsent (ends : List Ended) : Bool := ends.all fun e => decide (e = .absent)

/-- The failed group and every group behind it go again: once in a burst, and not after a later preparation failed. -/
def sendsAgain (ends : List Ended) (resent stopped : Bool) : Bool :=
  everyAbsent ends && !resent && !stopped

theorem holdsNone_iff (ends : List Ended) : holdsNone ends = true ↔ ∀ e ∈ ends, e ≠ .mayHold := by
  unfold holdsNone
  rw [List.all_eq_true]
  constructor
  · intro none e there same
    have free := none e there
    subst same
    simp [Ended.held] at free
  · intro none e there
    have free := none e there
    cases e with
    | mayHold => exact absurd rfl free
    | absent | spent => rfl

theorem everyAbsent_iff (ends : List Ended) : everyAbsent ends = true ↔ ∀ e ∈ ends, e = .absent := by
  unfold everyAbsent
  rw [List.all_eq_true]
  exact ⟨fun every e there => of_decide_eq_true (every e there), fun every e there => decide_eq_true (every e there)⟩

/-- A row of groups that goes again is held nowhere, so sending it puts no write into the log twice. -/
theorem sent_again_is_held_nowhere {ends : List Ended} {resent stopped : Bool}
    (again : sendsAgain ends resent stopped = true) : holdsNone ends = true := by
  unfold sendsAgain at again
  rw [Bool.and_eq_true, Bool.and_eq_true] at again
  refine (holdsNone_iff ends).mpr fun e there same => ?_
  have gone := (everyAbsent_iff ends).mp again.1.1 e there
  rw [same] at gone
  cases gone

/-- A burst with nothing in flight and an open gate can send, whatever its depth. -/
theorem first_group_may_go (depth : Nat) : maySend (some .opened) 0 depth false = true := by
  cases depth <;> simp [maySend]

/-- With an open gate and no bound of its own, a burst can send behind any number of groups. -/
@[simp] theorem unbounded_may_go (inFlight : Nat) : maySend (some .opened) inFlight 0 false = true := rfl

#print axioms holdsNone_iff
#print axioms everyAbsent_iff
#print axioms sent_again_is_held_nowhere

end RTDB.Writer.BurstStep
