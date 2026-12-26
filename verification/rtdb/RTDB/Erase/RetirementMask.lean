import Std

set_option autoImplicit false

namespace RTDB.Erase.RetirementMask

def routerEvidence (models line matchesLine : Bool) : Prop :=
  models = line ∧ (models = true → matchesLine = true)

def admitted (issuer position settled covered routers digest : Bool) : Prop :=
  issuer = true ∧ position = true ∧ settled = true ∧ covered = true ∧ routers = true ∧ digest = true

def exclusive (through floor : Nat) : Prop := through + 1 ≤ floor

theorem models_require_the_matching_line {issuer position settled covered routers digest models line matchesLine : Bool}
    (accepted : admitted issuer position settled covered routers digest)
    (evidence : routers = true ↔ routerEvidence models line matchesLine) (present : models = true) :
    line = true ∧ matchesLine = true := by
  obtain ⟨_, _, _, _, ok, _⟩ := accepted
  obtain ⟨same, matchesWhenPresent⟩ := evidence.mp ok
  exact ⟨same.symm.trans present, matchesWhenPresent present⟩

theorem missing_line_excludes_models {models matchesLine : Bool}
    (ok : routerEvidence models false matchesLine) : models = false := ok.1

theorem retired_positions_are_below_the_floor {position through floor : Nat}
    (retired : position ≤ through) (valid : exclusive through floor) : position < floor := by
  unfold exclusive at valid
  omega

end RTDB.Erase.RetirementMask
