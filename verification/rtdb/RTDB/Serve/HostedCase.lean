import Std

namespace RTDB.Serve.HostedCase

inductive Case where
  | ReadRequestBytes
  | ByteBudgetedSelectors
  | DueScope
  | ErasedAddress
  | RefusalQueryWork
  | RefusalSubmitWork
  | AnswerRecipeBudget
  | OrderedUnitBindingProposals
  | UnitBindingLineage
  | UnitBindingAdoption
  | FamilySubjectHits
  | FamilyMemberRelay
  | UnwitnessedRead
  | Join
  deriving DecidableEq, Repr

inductive Feature where
  | ReadRequestBytes
  | ByteBudgetedSelectors
  | PendingDuesScope
  | RowDueOwnerLineage
  | ChangeErasedAddress
  | RefusalQueryWork
  | QueryWorkPlan
  | RefusalSubmitWork
  | SharedAnswerRecipeBudget
  | OrderedUnitBindingProposals
  | UnitBindingLineage
  | UnitBindingAdoption
  | FamilySubjectHits
  | FamilyMemberRelay
  | UnwitnessedRead
  | Join
  deriving DecidableEq, Repr

def requiresFamily : Case → Bool
  | .OrderedUnitBindingProposals | .UnitBindingLineage | .UnitBindingAdoption
  | .FamilySubjectHits | .FamilyMemberRelay => true
  | _ => false

def features : Case → List Feature
  | .ReadRequestBytes => [.ReadRequestBytes]
  | .ByteBudgetedSelectors => [.ByteBudgetedSelectors]
  | .DueScope => [.PendingDuesScope, .RowDueOwnerLineage]
  | .ErasedAddress => [.ChangeErasedAddress]
  | .RefusalQueryWork => [.RefusalQueryWork, .QueryWorkPlan]
  | .RefusalSubmitWork => [.RefusalSubmitWork]
  | .AnswerRecipeBudget => [.SharedAnswerRecipeBudget]
  | .OrderedUnitBindingProposals => [.OrderedUnitBindingProposals]
  | .UnitBindingLineage => [.UnitBindingLineage]
  | .UnitBindingAdoption => [.UnitBindingAdoption]
  | .FamilySubjectHits => [.FamilySubjectHits]
  | .FamilyMemberRelay => [.FamilyMemberRelay]
  | .UnwitnessedRead => [.UnwitnessedRead]
  | .Join => [.Join]

/-- Every hosted capability has one responsible case, including secondary capabilities. -/
def owner : Feature → Case
  | .ReadRequestBytes => .ReadRequestBytes
  | .ByteBudgetedSelectors => .ByteBudgetedSelectors
  | .PendingDuesScope => .DueScope
  | .RowDueOwnerLineage => .DueScope
  | .ChangeErasedAddress => .ErasedAddress
  | .RefusalQueryWork => .RefusalQueryWork
  | .QueryWorkPlan => .RefusalQueryWork
  | .RefusalSubmitWork => .RefusalSubmitWork
  | .SharedAnswerRecipeBudget => .AnswerRecipeBudget
  | .OrderedUnitBindingProposals => .OrderedUnitBindingProposals
  | .UnitBindingLineage => .UnitBindingLineage
  | .UnitBindingAdoption => .UnitBindingAdoption
  | .FamilySubjectHits => .FamilySubjectHits
  | .FamilyMemberRelay => .FamilyMemberRelay
  | .UnwitnessedRead => .UnwitnessedRead
  | .Join => .Join

theorem coverage (c : Case) (f : Feature) : f ∈ features c ↔ owner f = c := by
  cases c <;> cases f <;> decide

def familyFeatures : List Feature :=
  [.OrderedUnitBindingProposals, .UnitBindingLineage, .UnitBindingAdoption,
   .FamilySubjectHits, .FamilyMemberRelay]

theorem fixture_exact (c : Case) (f : Feature) (h : f ∈ features c) :
    requiresFamily c = true ↔ f ∈ familyFeatures := by
  rw [← (coverage c f).mp h]
  cases f <;> decide

end RTDB.Serve.HostedCase
