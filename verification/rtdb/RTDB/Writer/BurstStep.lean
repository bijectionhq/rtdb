set_option autoImplicit false

/-!
# When the writer sends a group behind others

`writer/src/pipeline/writer/submission/burst_step.rs` decides when a burst sends its next group and what follows a group
that failed. These are the same rules. Link area `burst_step` binds them to the contracts that Verus area `burst_step`
checks, and `Writer.Session.step` takes its answers from here. Lean was not run on this file.
-/

namespace RTDB.Writer.BurstStep

/-- A refused claim waits for the earlier groups to drain. -/
inductive SendGate where
  | opened | drain
  deriving Repr, DecidableEq

/-- How a group in flight ended, from the first one that failed on. -/
inductive Ended where
  /-- No member of the log holds any of it, and its frames can be sent again. -/
  | absent
  /-- It landed, or a member may hold it. -/
  | mayHold
  deriving Repr, DecidableEq

/-- The gate can be absent before the burst acquires its authority.
A depth of zero permits any number of groups in flight. -/
def maySend (gate : Option SendGate) (inFlight depth : Nat) : Bool :=
  (match gate with
    | some .drain => false
    | _ => true) && (depth == 0 || decide (inFlight < depth))

def windowOpen (batches bytes slots budget : Nat) : Prop :=
  batches < slots ∧ bytes < budget

theorem dispatch_below_both_limits {batches bytes slots budget : Nat}
    (room : windowOpen batches bytes slots budget) : batches + 1 ≤ slots ∧ bytes + 1 ≤ budget :=
  ⟨room.1, room.2⟩

def Ended.held : Ended → Bool
  | .mayHold => true
  | .absent => false

/-- No member of the log holds any of these groups. -/
def holdsNone (ends : List Ended) : Bool := ends.all fun e => !e.held

/-- A definite refusal can spend one retry while preparation still runs. -/
def sendsAgain (ends : List Ended) (resent stopped : Bool) : Bool :=
  holdsNone ends && !resent && !stopped

/-- A roll requires resealing and leaves the definite retry budget unchanged. -/
def retryAllowed (ends : List Ended) (rolled resent stopped : Bool) : Bool :=
  sendsAgain ends (resent && !rolled) stopped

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
    | absent => rfl

/-- A row of groups that goes again is held nowhere, so sending it puts no write into the log twice. -/
theorem sent_again_is_held_nowhere {ends : List Ended} {resent stopped : Bool}
    (again : sendsAgain ends resent stopped = true) : holdsNone ends = true := by
  unfold sendsAgain at again
  rw [Bool.and_eq_true, Bool.and_eq_true] at again
  exact again.1.1

theorem roll_never_retries_uncertainty {ends : List Ended} {resent stopped : Bool}
    (uncertain : Ended.mayHold ∈ ends) : retryAllowed ends true resent stopped = false := by
  apply Bool.eq_false_iff.mpr
  intro allowed
  unfold retryAllowed at allowed
  exact (holdsNone_iff ends).mp (sent_again_is_held_nowhere allowed) .mayHold uncertain rfl

/-- A burst with nothing in flight and an open gate can send, whatever its depth. -/
theorem first_group_may_go (depth : Nat) : maySend (some .opened) 0 depth = true := by
  cases depth <;> simp [maySend]

/-- With an open gate and no bound of its own, a burst can send behind any number of groups. -/
@[simp] theorem unbounded_may_go (inFlight : Nat) : maySend (some .opened) inFlight 0 = true := rfl

#print axioms holdsNone_iff
#print axioms roll_never_retries_uncertainty
#print axioms dispatch_below_both_limits
#print axioms sent_again_is_held_nowhere

end RTDB.Writer.BurstStep
