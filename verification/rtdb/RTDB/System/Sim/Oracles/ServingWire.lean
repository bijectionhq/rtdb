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

private def controlStops (row : Json) : Except String (List ControlPlaneStop) := do
  if (← row.getObjValAs? String "kind") != "rtdb" then return []
  let sequence ← row.getObjValAs? Nat "seq"
  let node ← row.getObjValAs? Nat "node"
  let effects ← (← row.getObjVal? "effects").getArr?
  let mut stops := []
  for (effect, index) in effects.toList.zipIdx do
    let kind ← effect.getObjValAs? String "kind"
    if kind == "stop" || kind == "release" then
      let cause ← effect.getObjVal? "cause"
      if (← cause.getObjValAs? String "kind") == "control" then
        let source ← cause.getObjValAs? Nat "seq"
        unless 0 < source && source < sequence do
          throw "the stop cause must identify an earlier observation"
        stops := ⟨node, sequence, index, source⟩ :: stops
  return stops.reverse

def traceControlPlaneStops (input : String) : Except String (List ControlPlaneStop) := do
  let rows ← decodeFramedBody input
  let stops ← rows.mapM controlStops
  return stops.flatten

private def controlStopTrace (cause : String) : String :=
  String.intercalate "\n"
    [r#"{"kind":"start","version":2,"seed":0}"#,
     r#"{"kind":"route","seq":1,"identity":"node-0","database":7,"op":{"kind":"renew"},"result":{"kind":"unavailable"},"cause":[]}"#,
     r#"{"kind":"rtdb","seq":2,"node":0,"database":7,"event":{"kind":"lease_lost"},"effects":[{"kind":"stop","cause":"# ++ cause ++ "}],\"cause\":[]}",
     r#"{"kind":"finish","seq":3}"#]

#eval show IO Unit from do
  let triggered := controlStopTrace r#"{"kind":"control","seq":1}"#
  match traceControlPlaneStops triggered with
  | .ok stops =>
    unless stops == [⟨0, 2, 0, 1⟩] && !servingCauses.check (stops.map fun _ => .controlPlane) do
      throw (IO.userError "control-plane stop did not fail O-Serving")
  | _ => throw (IO.userError "control-plane stop was not recovered from its trace")
  let detached := controlStopTrace r#"{"kind":"control","seq":2}"#
  match traceControlPlaneStops detached with
  | .error "the stop cause must identify an earlier observation" => pure ()
  | _ => throw (IO.userError "a stop that cites itself was accepted")

end RTDB.System.Sim
