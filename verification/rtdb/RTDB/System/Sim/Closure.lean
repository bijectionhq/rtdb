import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

abbrev Cell := FaultClass × Phase

structure FaultPair where
  phase : Phase
  first : FaultClass
  second : FaultClass
  deriving DecidableEq, Repr

def FaultPair.reverse (pair : FaultPair) : FaultPair :=
  ⟨pair.phase, pair.second, pair.first⟩

def gatingPhases (campaign : Campaign) (spec : ClassSpec) : List Phase :=
  if spec.mode == .control then []
  else
    let phases := (spec.scopes.filter (fun scope => campaign.includes scope.gatesFrom)).flatMap Scope.phases
    phases.filter (availablePhases campaign).contains

def gatingCells (campaign : Campaign) : List Cell :=
  registry.flatMap (fun spec => (gatingPhases campaign spec).map (spec.cls, ·))

private def pairsFrom (campaign : Campaign) : List ClassSpec → List FaultPair
  | [] => []
  | first :: rest =>
    rest.flatMap (fun second =>
      if first.coApplicable second then
        let shared := (gatingPhases campaign first).filter (gatingPhases campaign second).contains
        shared.map (fun phase => ⟨phase, first.cls, second.cls⟩)
      else []) ++ pairsFrom campaign rest

def gatingPairs (campaign : Campaign) : List FaultPair :=
  pairsFrom campaign registry

def gatingControls (campaign : Campaign) : List Control :=
  controls.filter (fun control => campaign.includes control.gatesFrom)

structure Coverage where
  fired : List Cell
  pairs : List FaultPair
  exercised : List OracleId
  killed : List Control
  corpusGreen : Bool
  replayed : Bool
  failures : Nat

def Coverage.pairFired (coverage : Coverage) (pair : FaultPair) : Bool :=
  coverage.pairs.contains pair || coverage.pairs.contains pair.reverse

def gatingOracles (campaign : Campaign) : List OracleId :=
  (oracleCatalog.filter (fun (_, stage) => campaign.includes stage)).map Prod.fst

def closed (campaign : Campaign) (cov : Coverage) : Bool :=
  (gatingCells campaign).all cov.fired.contains &&
  (gatingPairs campaign).all cov.pairFired &&
  (gatingOracles campaign).all cov.exercised.contains &&
  (gatingControls campaign).all cov.killed.contains &&
  cov.corpusGreen && cov.replayed && cov.failures == 0

theorem closed_iff (campaign : Campaign) (cov : Coverage) :
    closed campaign cov = true ↔
      (∀ cell ∈ gatingCells campaign, cell ∈ cov.fired) ∧
      (∀ pair ∈ gatingPairs campaign, pair ∈ cov.pairs ∨ pair.reverse ∈ cov.pairs) ∧
      (∀ oracle ∈ gatingOracles campaign, oracle ∈ cov.exercised) ∧
      (∀ control ∈ gatingControls campaign, control ∈ cov.killed) ∧
      cov.corpusGreen = true ∧ cov.replayed = true ∧ cov.failures = 0 := by
  simp only [closed, Coverage.pairFired, List.all_eq_true, List.contains_iff_mem,
    Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq, and_assoc]

example : (.route, .steady) ∉ gatingCells ⟨.red, []⟩ := by decide
example : (.route, .steady) ∈ gatingCells ⟨.legacy, []⟩ := by decide
example : (.clock, .keeperGuard) ∉ gatingCells ⟨.legacy, []⟩ := by decide
example : (.gateway, .adapterServing) ∉ gatingCells ⟨.legacy, []⟩ := by decide
example : (.clock, .keeperGuard) ∈ gatingCells ⟨.next, []⟩ := by decide
example : (.gateway, .adapterServing) ∈ gatingCells ⟨.next, []⟩ := by decide
example : (.nameRegistry, .wake) ∉ gatingCells ⟨.next, []⟩ := by decide
example : (.nameRegistry, .create) ∈ gatingCells ⟨.next, [.elasticity]⟩ := by decide
example : (.zonePlusOne, .steady) ∈ gatingCells ⟨.next, [.archive]⟩ := by decide

end RTDB.System.Sim
