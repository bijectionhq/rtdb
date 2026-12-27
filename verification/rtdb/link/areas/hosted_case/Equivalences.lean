import RTDB.Link.Generated
import RTDB.Serve.HostedCase

namespace RTDB.Link.hosted_case

def toCase : HostedCase → RTDB.Serve.HostedCase.Case
  | .ReadRequestBytes => .ReadRequestBytes
  | .ByteBudgetedSelectors => .ByteBudgetedSelectors
  | .DueScope => .DueScope
  | .ErasedAddress => .ErasedAddress
  | .RefusalQueryWork => .RefusalQueryWork
  | .RefusalSubmitWork => .RefusalSubmitWork
  | .AnswerRecipeBudget => .AnswerRecipeBudget
  | .OrderedUnitBindingProposals => .OrderedUnitBindingProposals
  | .UnitBindingLineage => .UnitBindingLineage
  | .UnitBindingAdoption => .UnitBindingAdoption
  | .FamilySubjectHits => .FamilySubjectHits
  | .FamilyMemberRelay => .FamilyMemberRelay
  | .UnwitnessedRead => .UnwitnessedRead
  | .Join => .Join

def toFeature : Feature → RTDB.Serve.HostedCase.Feature
  | .ReadRequestBytes => .ReadRequestBytes
  | .ByteBudgetedSelectors => .ByteBudgetedSelectors
  | .PendingDuesScope => .PendingDuesScope
  | .RowDueOwnerLineage => .RowDueOwnerLineage
  | .ChangeErasedAddress => .ChangeErasedAddress
  | .RefusalQueryWork => .RefusalQueryWork
  | .QueryWorkPlan => .QueryWorkPlan
  | .RefusalSubmitWork => .RefusalSubmitWork
  | .SharedAnswerRecipeBudget => .SharedAnswerRecipeBudget
  | .OrderedUnitBindingProposals => .OrderedUnitBindingProposals
  | .UnitBindingLineage => .UnitBindingLineage
  | .UnitBindingAdoption => .UnitBindingAdoption
  | .FamilySubjectHits => .FamilySubjectHits
  | .FamilyMemberRelay => .FamilyMemberRelay
  | .UnwitnessedRead => .UnwitnessedRead
  | .Join => .Join

theorem link_requires_family_spec (c : HostedCase) :
    requires_family_spec c ↔ RTDB.Serve.HostedCase.requiresFamily (toCase c) = true := by
  cases c <;> rfl

theorem link_features_spec (c : HostedCase) :
    (features_spec c).map toFeature = RTDB.Serve.HostedCase.features (toCase c) := by
  cases c <;> rfl

#print axioms link_requires_family_spec
#print axioms link_features_spec
#print axioms RTDB.Serve.HostedCase.coverage
#print axioms RTDB.Serve.HostedCase.fixture_exact

end RTDB.Link.hosted_case
