import RTDB.Link.Generated
import RTDB.Query.Precedence

namespace RTDB.Link.sql_precedence

/-- `precedence::power`, the contract of `left`, is `Precedence.power`. -/
theorem link_power (level : RTDB.Query.Precedence.Level) :
    RTDB.Link.sql_precedence.power level = RTDB.Query.Precedence.power level := by
  cases level <;> rfl

/-- `precedence::binds`, the contract of `binds_at`, is `Precedence.binds`. -/
theorem link_binds (level : RTDB.Query.Precedence.Level) (floor : Nat) :
    RTDB.Link.sql_precedence.binds level floor ↔ RTDB.Query.Precedence.binds level floor = true := by
  unfold RTDB.Link.sql_precedence.binds RTDB.Query.Precedence.binds
  rw [decide_eq_true_eq, link_power]

#print axioms link_power
#print axioms link_binds

end RTDB.Link.sql_precedence
