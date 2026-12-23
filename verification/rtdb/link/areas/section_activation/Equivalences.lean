import RTDB.Link.Generated
import RTDB.Read.SectionHistory

/-! `index/src/activation_step.rs` `covered_spec`, `activates_spec`, `serves_spec`, `takes_over_spec`, `takes_model_spec`,
`missed_erase_spec`, `outlives_rows_spec` and `trains_again_spec`, the contracts of the functions of those names in Verus area `section_activation`, are the Lean definitions of the same names in
`RTDB.Read.SectionHistory`. -/

namespace RTDB.Link.section_activation

open RTDB.Read

def preparedOf : Preparation → SectionHistory.Prepared
  | .MatchingLiveStage => .staged
  | .TypedEvolutionWithoutStage => .evolved
  | .SqlDeclarationWithoutStage => .declared

theorem link_covered_spec (owners missing : Nat) :
    covered_spec owners missing ↔ SectionHistory.covered owners missing = true := by
  simp [covered_spec, SectionHistory.covered]

theorem link_activates_spec (preparation : Preparation) (held missing owners : Nat) :
    activates_spec preparation held missing owners ↔
      SectionHistory.activates (preparedOf preparation) held missing owners = true := by
  cases preparation <;>
    simp [activates_spec, covered_spec, SectionHistory.activates, SectionHistory.covered, preparedOf]

theorem link_serves_spec (activated : Option Nat) (cut : Nat) :
    serves_spec activated cut ↔ SectionHistory.serves activated cut = true := by
  cases activated <;> simp [serves_spec, SectionHistory.serves]

theorem link_takes_over_spec (held offered : Option Nat) (cut : Nat) :
    takes_over_spec held offered cut ↔ SectionHistory.takesOver held offered cut = true := by
  cases held <;> cases offered <;> simp [takes_over_spec, serves_spec, SectionHistory.takesOver, SectionHistory.serves]

theorem link_takes_model_spec (byUnit lostRow sameGeneration samePlace : Bool) :
    takes_model_spec byUnit lostRow sameGeneration samePlace ↔
      SectionHistory.takesModel byUnit lostRow sameGeneration samePlace = true := by
  cases byUnit <;> cases lostRow <;> cases sameGeneration <;> cases samePlace <;> simp [takes_model_spec, SectionHistory.takesModel]

theorem link_missed_erase_spec (staged : Nat) (learned : Option Nat) :
    missed_erase_spec staged learned ↔ SectionHistory.missedErase staged learned = true := by
  cases learned <;> simp [missed_erase_spec, SectionHistory.missedErase]

theorem link_outlives_rows_spec (staged floor : Nat) (changed : Bool) :
    outlives_rows_spec staged floor changed ↔ SectionHistory.outlivesRows staged floor changed = true := by
  cases changed <;> simp [outlives_rows_spec, SectionHistory.outlivesRows]

theorem link_trains_again_spec (now : Int) (taken : Option Int) (pause : Nat) :
    trains_again_spec now taken pause ↔ SectionHistory.trainsAgain now taken pause = true := by
  cases taken <;> simp [trains_again_spec, SectionHistory.trainsAgain]

#print axioms link_covered_spec
#print axioms link_activates_spec
#print axioms link_serves_spec
#print axioms link_takes_over_spec
#print axioms link_takes_model_spec
#print axioms link_missed_erase_spec
#print axioms link_outlives_rows_spec
#print axioms link_trains_again_spec

end RTDB.Link.section_activation
