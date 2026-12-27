import Std

namespace RTDB.Serve.HostedCase

inductive Case where
  | ReadRequestBytes
  | ByteBudgetedSelectors
  | ErasedAddress
  | RefusalQueryWork
  | RefusalSubmitWork
  | AnswerRecipeBudget
  | FamilyScopeKeys
  | UnwitnessedRead
  | Join
  deriving DecidableEq, Repr

inductive Feature where
  | ReadRequestBytes
  | ByteBudgetedSelectors
  | ChangeErasedAddress
  | RefusalQueryWork
  | QueryWorkPlan
  | RefusalSubmitWork
  | SharedAnswerRecipeBudget
  | FamilyScopeKeys
  | UnwitnessedRead
  | Join
  deriving DecidableEq, Repr

def requiresFamily : Case → Bool
  | .FamilyScopeKeys => true
  | _ => false

def features : Case → List Feature
  | .ReadRequestBytes => [.ReadRequestBytes]
  | .ByteBudgetedSelectors => [.ByteBudgetedSelectors]
  | .ErasedAddress => [.ChangeErasedAddress]
  | .RefusalQueryWork => [.RefusalQueryWork, .QueryWorkPlan]
  | .RefusalSubmitWork => [.RefusalSubmitWork]
  | .AnswerRecipeBudget => [.SharedAnswerRecipeBudget]
  | .FamilyScopeKeys => [.FamilyScopeKeys]
  | .UnwitnessedRead => [.UnwitnessedRead]
  | .Join => [.Join]

/-- Every hosted capability has one responsible case, including secondary capabilities. -/
def owner : Feature → Case
  | .ReadRequestBytes => .ReadRequestBytes
  | .ByteBudgetedSelectors => .ByteBudgetedSelectors
  | .ChangeErasedAddress => .ErasedAddress
  | .RefusalQueryWork => .RefusalQueryWork
  | .QueryWorkPlan => .RefusalQueryWork
  | .RefusalSubmitWork => .RefusalSubmitWork
  | .SharedAnswerRecipeBudget => .AnswerRecipeBudget
  | .FamilyScopeKeys => .FamilyScopeKeys
  | .UnwitnessedRead => .UnwitnessedRead
  | .Join => .Join

theorem coverage (c : Case) (f : Feature) : f ∈ features c ↔ owner f = c := by
  cases c <;> cases f <;> decide

def familyFeatures : List Feature :=
  [.FamilyScopeKeys]

theorem fixture_exact (c : Case) (f : Feature) (h : f ∈ features c) :
    requiresFamily c = true ↔ f ∈ familyFeatures := by
  rw [← (coverage c f).mp h]
  cases f <;> decide

end RTDB.Serve.HostedCase
