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

def admission (key fingerprint framed : Bool) (start commit : Int) (metadata applied : Bool) : Prop :=
  key = true ∧ fingerprint = true ∧ framed = false ∧ start ≤ commit ∧ metadata = false ∧ applied = true

def protectedCalibration (owner : Option Bool) : Prop :=
  owner ≠ some false

/-- A replacement of an existing calibration requires evidence of a different owner.
The recorded request must still be the applied, unframed request that named this receipt. -/
theorem replacement_requires_foreign_calibration {owner : Option Bool} {key fingerprint framed metadata applied ordered : Bool}
    {start commit : Int} {staged active written basis : Nat} (replaceable : ¬ protectedCalibration owner)
    (measuredAt : measured staged active written) (kept : retained ordered active basis)
    (record : admission key fingerprint framed start commit metadata applied) :
    owner = some false ∧ staged < basis ∧ staged < written ∧ key = true ∧ fingerprint = true ∧
      framed = false ∧ start ≤ commit ∧ metadata = false ∧ applied = true := by
  exact ⟨by simpa [protectedCalibration] using replaceable, Nat.lt_of_lt_of_le measuredAt.1 kept.2,
    Nat.lt_trans measuredAt.1 measuredAt.2, record⟩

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
