import RTDB.System.Sim.Wire

set_option autoImplicit false

namespace RTDB.System.Sim

open Lean

inductive ResourceBoundary where
  | admission | flush
  deriving DecidableEq, Repr

structure ResourceSample where
  sequence : Nat
  identity : String
  database : Option Nat
  boundary : ResourceBoundary
  dimension : String
  budget : ResourceObservation

private def resourceSample (row : Json) : Except String (Option ResourceSample) := do
  if (← row.getObjValAs? String "kind") != "resource" then return none
  let boundary ← match ← row.getObjValAs? String "at" with
    | "admission" => pure ResourceBoundary.admission
    | "flush" => pure ResourceBoundary.flush
    | atBoundary => throw s!"unknown resource boundary {atBoundary}"
  return some {
    sequence := ← row.getObjValAs? Nat "seq"
    identity := ← row.getObjValAs? String "identity"
    database := ← row.getObjValAs? (Option Nat) "database"
    boundary
    dimension := ← row.getObjValAs? String "dimension"
    budget := ⟨← row.getObjValAs? Nat "configured_bytes", ← row.getObjValAs? Nat "accounted_bytes"⟩
  }

def traceResourceSamples (input : String) : Except String (List ResourceSample) := do
  let rows ← decodeFramedBody input
  rows.filterMapM resourceSample

private def resourceTrace (accounted : String) : String :=
  String.intercalate "\n"
    [r#"{"kind":"start","version":2,"seed":0}"#,
     r#"{"kind":"phase","seq":1,"phase":"flush"}"#,
     r#"{"kind":"resource","seq":2,"identity":"node-0","database":7,"at":"flush","dimension":"resident","configured_bytes":4096,"accounted_bytes":"#
        ++ accounted ++ r#", "cause":[]}"#,
     r#"{"kind":"finish","seq":3}"#]

#eval show IO Unit from do
  match traceResourceSamples (resourceTrace "4097") with
  | .ok [sample] =>
    unless sample.sequence == 2 && sample.boundary == .flush && sample.dimension == "resident" &&
        !resourceBudget.check [sample.budget] do
      throw (IO.userError "resource overrun did not reach the budget oracle")
  | _ => throw (IO.userError "the trace did not yield its resource sample")
  match traceResourceSamples (resourceTrace "-1") with
  | .error _ => pure ()
  | .ok _ => throw (IO.userError "a negative resource byte count was accepted")

end RTDB.System.Sim
