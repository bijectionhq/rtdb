import Std

namespace RTDB.Writer.RouterCommit

def stage (staged commit : Nat) (model whole same binary : Bool) : Prop :=
  staged = commit ∧ model = true ∧ whole = true ∧ same = true ∧ binary = true

def ready (resident complete : Bool) : Prop :=
  resident = true ∧ complete = true

def current (taint same : Bool) : Prop :=
  taint = true ∨ same = true

def measured (staged active written : Nat) : Prop :=
  staged < active ∧ active < written

def retained (ordered : Bool) (active basis : Nat) : Prop :=
  ordered = true ∧ active ≤ basis

/-- A calibration at a retained activation uses a paired model strictly older than its basis and its record. -/
theorem calibration_has_prior_model {staged commit active written basis : Nat}
    {model whole same binary ordered : Bool}
    (paired : stage staged commit model whole same binary)
    (record : measured staged active written) (kept : retained ordered active basis) :
    commit < basis ∧ commit < written ∧ same = true ∧ ordered = true := by
  rw [← paired.1]
  exact ⟨Nat.lt_of_lt_of_le record.1 kept.2, Nat.lt_trans record.1 record.2, paired.2.2.2.1, kept.1⟩

theorem activation_requires_current_backfill {same resident complete : Bool}
    (plan : current false same) (coverage : ready resident complete) :
    same = true ∧ resident = true ∧ complete = true := by
  simp [current] at plan
  exact ⟨plan, coverage⟩

end RTDB.Writer.RouterCommit
