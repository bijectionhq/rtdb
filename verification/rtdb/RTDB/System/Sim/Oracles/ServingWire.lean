import RTDB.System.Sim.Wire
import RTDB.System.Sim.Oracles.Serving

set_option autoImplicit false

namespace RTDB.System.Sim

open Lean

structure ControlPlaneStop where
  node : Nat
  row : Nat
  effect : Nat
  cause : Nat
  deriving DecidableEq, Repr

private def scopedStream (row : Json) : Option Nat := do
  let kind ← (row.getObjValAs? String "kind").toOption
  if kind != "stream" then none else
    let contract ← (row.getObjValAs? String "contract").toOption
    let authorization ← (row.getObjValAs? String "authorization").toOption
    if contract == "next" && authorization == "scope" then
      (row.getObjValAs? Nat "stream").toOption
    else none

private def requestedOperation (streams : List Nat) (sequence index : Nat) (row : Json) :
    Except String (Option Json) := do
  if (← row.getObjValAs? String "kind") != "call" then return none
  if !(streams.contains (← row.getObjValAs? Nat "stream")) then return none
  if (← row.getObjValAs? Nat "seq") <= sequence then return none
  if (row.getObjValAs? (Array Nat) "request").toOption != some #[sequence, index] then return none
  return some (← row.getObjVal? "op")

private def matchesRelease (streams : List Nat) (sequence index epoch : Nat) (target : Option Nat)
    (row : Json) : Except String Bool := do
  let some op ← requestedOperation streams sequence index row | return false
  if (← op.getObjValAs? String "kind") != "release" then return false
  return (← op.getObjValAs? Nat "epoch") == epoch && (← op.getObjValAs? (Option Nat) "to") == target

private def matchesEnd (streams : List Nat) (sequence index epoch position : Nat)
    (row : Json) : Except String Bool := do
  let some op ← requestedOperation streams sequence index row | return false
  if (← op.getObjValAs? String "kind") != "end" then return false
  return (← op.getObjValAs? Nat "epoch") == epoch && (← op.getObjValAs? Nat "size") == position

private def controlStops (trace : FramedWholeCell) (scopedStreams : List Nat)
    (row : Json) : Except String (List ControlPlaneStop) := do
  if (← row.getObjValAs? String "kind") != "rtdb" then return []
  let sequence ← row.getObjValAs? Nat "seq"
  let node ← row.getObjValAs? Nat "node"
  let effects ← (← row.getObjVal? "effects").getArr?
  let mut stops := []
  let mut demoted := false
  for (effect, index) in effects.toList.zipIdx do
    let kind ← effect.getObjValAs? String "kind"
    match kind with
    | "demote" => demoted := true
    | "serve" => demoted := false
    | "stop" | "release" =>
      match effect.getObjVal? "cause" with
      | .ok cause =>
        if (← cause.getObjValAs? String "kind") == "control" then
          let source ← cause.getObjValAs? Nat "seq"
          unless 0 < source && source < sequence do
            throw "the stop cause must identify an earlier observation"
          stops := ⟨node, sequence, index, source⟩ :: stops
      | .error reason =>
        unless trace.format == .v3 && kind == "release" do throw reason
        unless demoted do throw "scoped Release requires preceding demotion"
        let epoch ← effect.getObjValAs? Nat "epoch"
        let target ← effect.getObjValAs? (Option Nat) "to"
        unless ← trace.body.anyM (matchesRelease scopedStreams sequence index epoch target) do
          throw "scoped release effect has no matching keeper call"
    | "end" =>
      if trace.format == .v3 then
        unless demoted do throw "scoped End requires preceding demotion"
        let epoch ← effect.getObjValAs? Nat "epoch"
        let position ← effect.getObjValAs? Nat "at"
        unless ← trace.body.anyM (matchesEnd scopedStreams sequence index epoch position) do
          throw "scoped end effect has no matching keeper call"
    | _ => pure ()
  return stops.reverse

def traceControlPlaneStops (input : String) : Except String (List ControlPlaneStop) := do
  let trace ← decodeFramedWholeCell input
  let scopedStreams := trace.body.filterMap scopedStream
  let stops ← trace.body.mapM (controlStops trace scopedStreams)
  return stops.flatten

private def controlStopTrace (cause : String) : String :=
  String.intercalate "\n"
    [r#"{"kind":"start","version":2,"seed":0}"#,
     r#"{"kind":"route","seq":1,"identity":"node-0","database":7,"op":{"kind":"renew"},"result":{"kind":"unavailable"},"cause":[]}"#,
     r#"{"kind":"rtdb","seq":2,"node":0,"database":7,"event":{"kind":"lease_lost"},"effects":[{"kind":"stop","cause":"# ++ cause ++ "}],\"cause\":[]}",
     r#"{"kind":"finish","seq":3}"#]

private def scopedReleaseTrace : String := r#"{"kind":"start","version":3,"seed":0}
{"kind":"stream","seq":1,"stream":10,"contract":"next","authorization":"scope","writer":{"cell":"cell","pool":"writers"},"reader":{"cell":"cell","pool":"readers"}}
{"kind":"rtdb","seq":2,"node":0,"database":7,"event":{"kind":"release","to":2,"retire":false},"effects":[{"kind":"demote"},{"kind":"release","epoch":1,"to":2}],"cause":[]}
{"kind":"call","seq":3,"stream":10,"request":[2,1],"op":{"kind":"release","epoch":1,"to":2}}
{"kind":"reply","seq":4,"call":3,"result":{"kind":"unavailable"}}
{"kind":"finish","seq":5}"#

private def scopedEndTrace : String := r#"{"kind":"start","version":3,"seed":0}
{"kind":"stream","seq":1,"stream":10,"contract":"next","authorization":"scope","writer":{"cell":"cell","pool":"writers"},"reader":{"cell":"cell","pool":"readers"}}
{"kind":"rtdb","seq":2,"node":0,"database":7,"event":{"kind":"release","to":null,"retire":true},"effects":[{"kind":"demote"},{"kind":"end","epoch":1,"at":3}],"cause":[]}
{"kind":"call","seq":3,"stream":10,"request":[2,1],"op":{"kind":"end","epoch":1,"size":3,"dispose":false}}
{"kind":"reply","seq":4,"call":3,"result":{"kind":"unavailable"}}
{"kind":"finish","seq":5}"#

#eval show IO Unit from do
  let triggered := controlStopTrace r#"{"kind":"control","seq":1}"#
  for input in [triggered, triggered.replace "\"version\":2" "\"version\":3"] do
    match traceControlPlaneStops input with
    | .ok stops =>
      unless stops == [⟨0, 2, 0, 1⟩] && !servingCauses.check (stops.map fun _ => .controlPlane) do
        throw (IO.userError "control-plane stop did not fail O-Serving")
    | _ => throw (IO.userError "control-plane stop was not recovered from its trace")
  let detached := controlStopTrace r#"{"kind":"control","seq":2}"#
  match traceControlPlaneStops detached with
  | .error "the stop cause must identify an earlier observation" => pure ()
  | _ => throw (IO.userError "a stop that cites itself was accepted")

#eval show IO Unit from do
  let afterApply := scopedReleaseTrace.replace
    r#""event":{"kind":"release","to":2,"retire":false}"# r#""event":{"kind":"applied","through":5}"#
  for input in [scopedReleaseTrace, scopedReleaseTrace.replace "\"to\":2" "\"to\":null", afterApply] do
    match traceControlPlaneStops input with
    | .ok [] => pure ()
    | _ => throw (IO.userError "a scoped Release invocation was treated as a control-plane stop")
  let wrongEffect := scopedReleaseTrace.replace "\"request\":[2,1]" "\"request\":[2,0]"
  let legacyStream := scopedReleaseTrace.replace
    r#""contract":"next","authorization":"scope""# r#""contract":"legacy","authorization":"legacy_identity""#
  let differentEpoch := scopedReleaseTrace.replace
    "\"op\":{\"kind\":\"release\",\"epoch\":1" "\"op\":{\"kind\":\"release\",\"epoch\":2"
  for input in [wrongEffect, legacyStream, differentEpoch] do
    match traceControlPlaneStops input with
    | .error "scoped release effect has no matching keeper call" => pure ()
    | _ => throw (IO.userError "a Release effect without a matching scoped call was accepted")
  match traceControlPlaneStops (scopedReleaseTrace.replace "\"version\":3" "\"version\":2") with
  | .error _ => pure ()
  | _ => throw (IO.userError "a version 2 release effect without a cause was accepted")

#eval show IO Unit from do
  let missing := scopedReleaseTrace.replace r#"{"kind":"demote"},"# r#"{"kind":"ack"},"#
  let resumed := (scopedReleaseTrace.replace r#"{"kind":"demote"},"# r#"{"kind":"demote"},{"kind":"serve"},"#)
    |>.replace "\"request\":[2,1]" "\"request\":[2,2]"
  for input in [missing, resumed] do
    match traceControlPlaneStops input with
    | .error "scoped Release requires preceding demotion" => pure ()
    | _ => throw (IO.userError "a scoped Release without an effective demotion was accepted")

#eval show IO Unit from do
  match traceControlPlaneStops scopedEndTrace with
  | .ok [] => pure ()
  | _ => throw (IO.userError "a scoped End invocation was treated as a control-plane stop")
  let missing := scopedEndTrace.replace r#"{"kind":"demote"}"# r#"{"kind":"ack"}"#
  match traceControlPlaneStops missing with
  | .error "scoped End requires preceding demotion" => pure ()
  | _ => throw (IO.userError "a scoped End without prior demotion was accepted")
  let wrongSize := scopedEndTrace.replace "\"size\":3" "\"size\":4"
  let wrongEffect := scopedEndTrace.replace "\"request\":[2,1]" "\"request\":[2,0]"
  for input in [wrongSize, wrongEffect] do
    match traceControlPlaneStops input with
    | .error "scoped end effect has no matching keeper call" => pure ()
    | _ => throw (IO.userError "a scoped End without a matching keeper call was accepted")

end RTDB.System.Sim
