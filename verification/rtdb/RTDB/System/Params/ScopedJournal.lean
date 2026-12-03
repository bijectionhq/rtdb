import RTDB.System.Params

set_option autoImplicit false

namespace RTDB.System

/-- OD-SP4 placement for journals using the scoped contract. -/
inductive ScopedJournalRole where
  | data
  | regionAnchor
  deriving DecidableEq

def ScopedJournalRole.ensembleRole : ScopedJournalRole → StreamRole
  | .data => .application
  | .regionAnchor => .journal

/-- Zones index the three failure domains of the deployed cell. -/
abbrev AdmittedScopedEnsemble (role : ScopedJournalRole) {Keeper : Type}
    (members : List Keeper) (zoneOf : Keeper → Fin 3) : Prop :=
  AdmittedEnsemble role.ensembleRole members zoneOf

private theorem scoped_zone_counts {Keeper : Type} (members : List Keeper) (zoneOf : Keeper → Fin 3) :
    members.countP (fun keeper => decide (zoneOf keeper = 0)) +
      members.countP (fun keeper => decide (zoneOf keeper = 1)) +
      members.countP (fun keeper => decide (zoneOf keeper = 2)) = members.length := by
  induction members with
  | nil => rfl
  | cons keeper rest ih =>
    have bounds := (zoneOf keeper).isLt
    have choices : (zoneOf keeper).val = 0 ∨ (zoneOf keeper).val = 1 ∨ (zoneOf keeper).val = 2 := by omega
    rcases choices with zero | one | two
    · have zone : zoneOf keeper = 0 := Fin.ext zero
      simp [zone]
      omega
    · have zone : zoneOf keeper = 1 := Fin.ext one
      simp [zone]
      omega
    · have zone : zoneOf keeper = 2 := Fin.ext two
      simp [zone]
      omega

theorem scoped_data_uses_one_voter_per_zone {Keeper : Type} {members : List Keeper} {zoneOf : Keeper → Fin 3}
    (admitted : AdmittedScopedEnsemble .data members zoneOf) :
    members.countP (fun keeper => decide (zoneOf keeper = 0)) = 1 ∧
      members.countP (fun keeper => decide (zoneOf keeper = 1)) = 1 ∧
      members.countP (fun keeper => decide (zoneOf keeper = 2)) = 1 := by
  have size := admitted.size
  have zero := admitted.zoneLimit 0
  have one := admitted.zoneLimit 1
  have two := admitted.zoneLimit 2
  simp only [ScopedJournalRole.ensembleRole, StreamRole.ensembleSize, StreamRole.faultBudget] at size zero one two
  have total := scoped_zone_counts members zoneOf
  omega

theorem scoped_region_anchor_uses_two_two_one {Keeper : Type} {members : List Keeper} {zoneOf : Keeper → Fin 3}
    (admitted : AdmittedScopedEnsemble .regionAnchor members zoneOf) :
    let a := members.countP (fun keeper => decide (zoneOf keeper = 0))
    let b := members.countP (fun keeper => decide (zoneOf keeper = 1))
    let c := members.countP (fun keeper => decide (zoneOf keeper = 2))
    (a = 1 ∧ b = 2 ∧ c = 2) ∨ (a = 2 ∧ b = 1 ∧ c = 2) ∨ (a = 2 ∧ b = 2 ∧ c = 1) := by
  dsimp only
  have size := admitted.size
  have zero := admitted.zoneLimit 0
  have one := admitted.zoneLimit 1
  have two := admitted.zoneLimit 2
  simp only [ScopedJournalRole.ensembleRole, StreamRole.ensembleSize, StreamRole.faultBudget] at size zero one two
  have total := scoped_zone_counts members zoneOf
  omega

theorem three_voters_cannot_form_the_region_anchor {Keeper : Type} {members : List Keeper} {zoneOf : Keeper → Fin 3}
    (three : members.length = 3) : ¬ AdmittedScopedEnsemble .regionAnchor members zoneOf := by
  intro admitted
  have size : members.length = 5 := admitted.size
  omega

end RTDB.System
