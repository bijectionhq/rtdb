import RTDB.Link.Generated
import RTDB.Log.VersionCeiling

namespace RTDB.Link.ceiling_stride

open RTDB.Log.VersionCeiling

def purposeOf : Purpose → Access
  | .raise => .Raise
  | .successor => .Successor

def changeOf : Amendment → Change
  | .keep value => .Keep value
  | .write value => .Write value

theorem link_permits (purpose : Purpose) (ended : Bool) :
    permits (purposeOf purpose) ended ↔ permitted purpose ended := by
  cases purpose <;> cases ended <;> simp [permits, purposeOf, permitted]

theorem link_reaches (held : Option Nat) (asked : Nat) :
    reaches held asked = readback held asked := by
  cases held <;> simp [reaches, readback]

theorem link_plan (held : Option Nat) (asked : Nat) :
    plan held asked = changeOf (amend held asked) := by
  cases held with
  | none => rfl
  | some value =>
    by_cases enough : asked ≤ value <;> simp [plan, changeOf, amend, readback, enough]

#print axioms link_permits
#print axioms link_reaches
#print axioms link_plan

end RTDB.Link.ceiling_stride
