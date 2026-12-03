import RTDB.System.Sim.Faults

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
