import Lean.Data.Json
import RTDB.System.Sim.Lifecycle
import RTDB.System.Sim.Registry

set_option autoImplicit false

namespace RTDB.System.Sim

open Lean

private def parsePhase (name : String) : Except String Phase :=
  match name with
  | "steady" => .ok .steady
  | "takeover" => .ok .takeover
  | "flush" => .ok .flush
  | "publish" => .ok .publish
  | "fork" => .ok .fork
  | "park" => .ok .park
  | "wake" => .ok .wake
  | "eraseWindow" => .ok .eraseWindow
  | "lossWindow" => .ok .lossWindow
  | "afterRepair" => .ok .afterRepair
  | "afterLoss" => .ok .afterLoss
  | "extend" => .ok .extend
  | "archive" => .ok .archive
  | "move" => .ok .move
  | "drain" => .ok .drain
  | "scaleIn" => .ok .scaleIn
  | "deploy" => .ok .deploy
  | "issue" => .ok .issue
  | "collect" => .ok .collect
  | "create" => .ok .create
  | "drop" => .ok .drop
  | "restore" => .ok .restore
  | _ => .error s!"unknown workload phase {name}"

private def decodeFault (row : Json) (sequence : Nat) (phase : Option Phase) :
    Except String FaultEvent := do
  let rowPhase ← parsePhase (← row.getObjValAs? String "phase")
  unless phase == some rowPhase do
    throw "fault phase differs from the current phase marker"
  let className ← row.getObjValAs? String "class"
  let some spec := registry.find? (fun spec => spec.cls.name == className)
    | throw s!"unknown fault class {className}"
  let target ← row.getObjVal? "target"
  let targetKind ← target.getObjValAs? String "kind"
  let targetId ← target.getObjValAs? String "id"
  let faultId ← row.getObjValAs? Nat "fault"
  let fault := ⟨faultId, spec.cls, ⟨targetKind, targetId⟩⟩
  let cause ← row.getObjValAs? (List Nat) "cause"
  unless cause.all (fun source => 0 < source && source < sequence) do
    throw "fault cause must identify an earlier trace row"
  match ← row.getObjValAs? String "state" with
  | "armed" => return .armed fault
  | "fired" =>
    if cause.isEmpty then throw "fault fired without an observed cause"
    else return .fired fault
  | "healed" => return .healed fault
  | state => throw s!"unknown fault state {state}"

private def decodeRows (expected : Nat) (phase : Option Phase) (events : List FaultEvent) :
    List String → Except String (List FaultEvent)
  | [] => .error "trace has no finish row"
  | line :: rest => do
    let row ← Json.parse line
    let sequence ← row.getObjValAs? Nat "seq"
    unless sequence == expected do
      throw s!"expected row {expected}, found {sequence}"
    match ← row.getObjValAs? String "kind" with
    | "start" => throw "trace has a second start row"
    | "finish" =>
      if rest.isEmpty then return events.reverse
      else throw "trace has rows after finish"
    | "phase" =>
      let next ← parsePhase (← row.getObjValAs? String "phase")
      decodeRows (expected + 1) (some next) (.phase sequence next :: events) rest
    | "fault" =>
      let fault ← decodeFault row sequence phase
      decodeRows (expected + 1) phase (fault :: events) rest
    | _ => decodeRows (expected + 1) phase events rest

def decodeFaultEvents (input : String) : Except String (List FaultEvent) := do
  let lines := input.splitOn "\n"
  let lines := match lines.reverse with
    | "" :: rest => rest.reverse
    | _ => lines
  let start :: rows := lines | throw "trace has no start row"
  let start ← Json.parse start
  let kind ← start.getObjValAs? String "kind"
  let version ← start.getObjValAs? Nat "version"
  let _ ← start.getObjValAs? Nat "seed"
  unless kind == "start" && version == 2 do
    throw "expected a version 2 trace start row"
  decodeRows 1 none [] rows

def traceFaultCoverage (input : String) : Except String FaultCoverage := do
  let events ← decodeFaultEvents input
  match faultCoverage events with
  | some covered => return covered
  | none => throw "invalid fault lifecycle"

private def faultTrace : String := r#"{"kind":"start","version":2,"seed":0}
{"kind":"phase","seq":1,"phase":"takeover"}
{"kind":"fault","seq":2,"phase":"takeover","class":"FC-NET","fault":5,"target":{"kind":"link","id":"router-0/route-0"},"state":"armed","cause":[]}
{"kind":"route","seq":3,"identity":"router-0","database":7,"op":{"kind":"get"},"result":{"kind":"unavailable"},"cause":[]}
{"kind":"fault","seq":4,"phase":"takeover","class":"FC-NET","fault":5,"target":{"kind":"link","id":"router-0/route-0"},"state":"fired","cause":[3]}
"#

#eval show IO Unit from do
  match traceFaultCoverage (faultTrace ++ r#"{"kind":"finish","seq":5}"#) with
  | .error "invalid fault lifecycle" => pure ()
  | _ => throw (IO.userError "the trace with an unhealed fault was not rejected by lifecycle validation")

#eval show IO Unit from do
  let healed := r#"{"kind":"fault","seq":5,"phase":"takeover","class":"FC-NET","fault":5,"target":{"kind":"link","id":"router-0/route-0"},"state":"healed","cause":[]}
{"kind":"finish","seq":6}"#
  match traceFaultCoverage (faultTrace ++ healed) with
  | .ok facts =>
    unless facts.fired == [(.net, .takeover)] && facts.pairs.isEmpty do
      throw (IO.userError "the healed trace produced incorrect coverage")
  | .error reason => throw (IO.userError reason)

end RTDB.System.Sim
