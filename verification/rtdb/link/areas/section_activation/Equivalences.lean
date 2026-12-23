import RTDB.Link.Generated
import RTDB.Read.SectionHistory

/-! `index/src/activation_step.rs` `covered_spec`, `activates_spec`, `serves_spec` and `takes_over_spec`, the contracts of `covered`,
`activates`, `serves` and `takes_over` in Verus area `section_activation`, are the Lean definitions of the same names in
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

#print axioms link_covered_spec
#print axioms link_activates_spec
#print axioms link_serves_spec
#print axioms link_takes_over_spec

end RTDB.Link.section_activation
