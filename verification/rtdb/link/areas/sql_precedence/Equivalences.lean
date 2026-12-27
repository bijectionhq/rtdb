import RTDB.Link.Generated
import RTDB.Query.Precedence

namespace RTDB.Link.sql_precedence

/-- `precedence::power`, the contract of `left`, is `Precedence.power`. -/
theorem link_power (level : RTDB.Query.Precedence.Level) :
    (RTDB.Link.sql_precedence.power level).toNat = RTDB.Query.Precedence.power level := by
  cases level <;> rfl

/-- `precedence::binds`, the contract of `binds_at`, is `Precedence.binds`. -/
theorem link_binds (level : RTDB.Query.Precedence.Level) (floor : UInt8) :
    RTDB.Link.sql_precedence.binds level floor ↔ RTDB.Query.Precedence.binds level floor.toNat = true := by
  unfold RTDB.Link.sql_precedence.binds RTDB.Query.Precedence.binds
  rw [decide_eq_true_eq, ← link_power]
  exact UInt8.le_iff_toNat_le

/-- The machine increment used for the right operand cannot wrap, even at the tightest level. -/
theorem right_floor (level : RTDB.Query.Precedence.Level) :
    (power level + 1).toNat = RTDB.Query.Precedence.power level + 1 := by
  cases level <;> rfl

/-- Both refusal and the exact recursive floor agree with the unbounded parser model. -/
theorem link_operand_floor_spec (level : RTDB.Query.Precedence.Level) (floor : UInt8) :
    (operand_floor_spec level floor).map UInt8.toNat = RTDB.Query.Precedence.operandFloor level floor.toNat := by
  by_cases accepted : binds level floor
  · have h := (link_binds level floor).mp accepted
    simp only [operand_floor_spec, accepted, ↓reduceIte, RTDB.Query.Precedence.operandFloor, h]
    cases level <;> rfl
  · have h : ¬ RTDB.Query.Precedence.binds level floor.toNat = true := mt (link_binds level floor).mpr accepted
    simp only [operand_floor_spec, accepted, ↓reduceIte, RTDB.Query.Precedence.operandFloor, h]
    rfl

/-- Compose two generated decisions without replacing the intermediate machine floor by a chosen level. -/
theorem nested_operand (parent next : RTDB.Query.Precedence.Level) (floor : UInt8) (rhs : Nat) :
    ((operand_floor_spec parent floor).bind (operand_floor_spec next)).map UInt8.toNat = some rhs ↔
      binds parent floor ∧ parent.rank < next.rank ∧ RTDB.Query.Precedence.power next + 1 = rhs := by
  rw [link_binds, ← RTDB.Query.Precedence.nested_iff, ← link_operand_floor_spec]
  cases operand_floor_spec parent floor with
  | none => rfl
  | some inner =>
    change (operand_floor_spec next inner).map UInt8.toNat = some rhs ↔
      RTDB.Query.Precedence.operandFloor next inner.toNat = some rhs
    rw [link_operand_floor_spec]

/-- In the right operand the generated test admits exactly the tighter levels. -/
theorem right_operand (next parent : RTDB.Query.Precedence.Level) :
    binds next (power parent + 1) ↔ parent.rank < next.rank := by
  rw [link_binds, right_floor, RTDB.Query.Precedence.binds_right_iff]

/-- Every accepted infix step increases the floor, excludes itself and retains exactly tighter levels. -/
theorem operand_progress (level : RTDB.Query.Precedence.Level) (floor : UInt8)
    (accepted : binds level floor) :
    floor.toNat < (power level + 1).toNat ∧ ¬ binds level (power level + 1) ∧
      ∀ next, binds next (power level + 1) ↔ level.rank < next.rank := by
  have bound := (link_binds level floor).mp accepted
  unfold RTDB.Query.Precedence.binds at bound
  rw [right_floor, right_operand level level]
  exact ⟨Nat.lt_succ_of_le (of_decide_eq_true bound), Nat.lt_irrefl _, fun next => right_operand next level⟩

/-- Consecutive JSON steps associate to the left even inside a signed expression. -/
theorem json_chain :
    binds .json (power .sign) ∧ ¬ binds .json (power .json + 1) := by
  rw [link_binds, link_power, RTDB.Query.Precedence.binds_left_iff, right_operand]
  decide

#print axioms link_power
#print axioms link_binds
#print axioms right_floor
#print axioms link_operand_floor_spec
#print axioms nested_operand
#print axioms right_operand
#print axioms operand_progress
#print axioms json_chain

end RTDB.Link.sql_precedence
