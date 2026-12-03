import RTDB.System.Sim.Closure

set_option autoImplicit false

namespace RTDB.System.Sim

def FaultClass.name : FaultClass → String
  | .crash => "FC-CRASH"
  | .media => "FC-MEDIA"
  | .net => "FC-NET"
  | .clock => "FC-CLOCK"
  | .clockBeyond => "FC-CLOCK-BEYOND"
  | .route => "FC-ROUTE"
  | .reconciler => "FC-RECONCILER"
  | .slowNode => "FC-SLOW-NODE"
  | .deploy => "FC-DEPLOY"
  | .object => "FC-OBJ"
  | .objectViolation => "FC-OBJ-VIOLATION"
  | .key => "FC-KEY"
  | .gateway => "FC-GATEWAY"
  | .keeper => "FC-KEEPER"
  | .majorityLoss => "FC-MAJORITY-LOSS"
  | .custodian => "FC-CUSTODIAN"
  | .sealExtend => "FC-SEAL-EXTEND"
  | .worker => "FC-WORKER"
  | .principal => "FC-PRINCIPAL"
  | .load => "FC-LOAD"
  | .issuer => "FC-ISSUER"
  | .scale => "FC-SCALE"
  | .gray => "FC-GRAY"
  | .nameRegistry => "FC-REGISTRY"
  | .zone => "FC-ZONE"
  | .zonePlusOne => "FC-ZONE+1"

def Workstream.name : Workstream → String
  | .storage => "EG-W3"
  | .workers => "EG-W4"
  | .routing => "EG-W5"
  | .segments => "EG-W6"
  | .archive => "EG-W7"
  | .security => "EG-W8"
  | .elasticity => "EG-W9"
  | .objectLoglet => "EG-W10"
  | .readers => "EG-W11"
  | .cells => "EG-W12"

def Stage.name : Stage → String
  | .phase1aRed => "Phase 1a"
  | .takeoverSwitch => "W1-6"
  | .phase1b => "Phase 1b"
  | .endgame workstream => workstream.name

private def constructorName {α : Type} [Repr α] (value : α) : String :=
  ((reprStr value).splitOn ".").getLast!

def Phase.name (phase : Phase) : String :=
  constructorName phase

def redTargets : List Cell :=
  (gatingCells ⟨.legacy, []⟩).filter fun (cls, _) =>
    cls == .route || cls == .reconciler || cls == .slowNode

def planningTargets (campaign : Campaign) : String :=
  let singles := (gatingCells campaign).map fun (cls, phase) =>
    s!"cell\t{phase.name}\t{cls.name}"
  let pairs := (gatingPairs campaign).map fun pair =>
    s!"pair\t{pair.phase.name}\t{pair.first.name}\t{pair.second.name}"
  let red := if campaign.readiness == .red then
      redTargets.map (fun (cls, phase) => s!"red\t{phase.name}\t{cls.name}")
    else []
  String.intercalate "\n" (["rtdb-cell-targets-v1"] ++ singles ++ pairs ++ red) ++ "\n"

example : (.route, .takeover) ∈ redTargets := by decide
example : (.custodian, .takeover) ∉ redTargets := by decide

private def markdownRow (spec : ClassSpec) : String :=
  let scopes := spec.scopes.map fun scope =>
    s!"{scope.gatesFrom.name}: {String.intercalate ", " (scope.phases.map constructorName)}"
  let controls := spec.controls.map fun control =>
    s!"{control.name} (O-{(constructorName control.oracle).capitalize}, {control.gatesFrom.name})"
  let pairings := registry.filter (spec.coApplicable ·) |>.map (·.cls.name)
  let fields := [spec.cls.name, constructorName spec.mode, String.intercalate "<br>" scopes,
    spec.protection, String.intercalate ", " (spec.exercises.map constructorName),
    String.intercalate ", " pairings, String.intercalate "<br>" controls]
  "| " ++ String.intercalate " | " fields ++ " |"

def registryMarkdown : String :=
  let header := [
    "# Whole-cell fault registry",
    "",
    "Generated from the Lean fault registry by `closure.py --emit-registry`.",
    "",
    "| Class | Mode | Gating phases | Protection | Assumptions | Co-applicable classes | Controls |",
    "| --- | --- | --- | --- | --- | --- | --- |"]
  String.intercalate "\n" (header ++ registry.map markdownRow) ++ "\n"

end RTDB.System.Sim
