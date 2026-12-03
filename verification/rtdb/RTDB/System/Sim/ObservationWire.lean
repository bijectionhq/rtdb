import RTDB.System.Sim.Wire
import RTDB.System.Sim.Oracles.Erase

set_option autoImplicit false

namespace RTDB.System.Sim

open Lean

inductive ClockValue where
  | wall (micros : Int)
  | monotonic (micros : Nat)
  deriving DecidableEq, Repr

structure ClockSample where
  sequence : Nat
  identity : String
  virtualMicros : Nat
  value : ClockValue
  deriving DecidableEq, Repr

private def clockSample (row : Json) : Except String (Option ClockSample) := do
  if (← row.getObjValAs? String "kind") != "clock" then return none
  let value ← match ← row.getObjValAs? String "clock" with
    | "wall" => pure (ClockValue.wall (← row.getObjValAs? Int "value_micros"))
    | "monotonic" => pure (.monotonic (← row.getObjValAs? Nat "value_micros"))
    | kind => throw s!"unknown clock sample {kind}"
  return some ⟨← row.getObjValAs? Nat "seq", ← row.getObjValAs? String "identity",
    ← row.getObjValAs? Nat "virtual_micros", value⟩

def traceClockSamples (input : String) : Except String (List ClockSample) := do
  (← decodeFramedBody input).filterMapM clockSample

structure CanarySample where
  sequence : Nat
  medium : String
  canary : String
  result : CanaryResult
  causes : List Nat
  deriving DecidableEq, Repr

private def canarySample (row : Json) : Except String (Option CanarySample) := do
  if (← row.getObjValAs? String "kind") != "canary" then return none
  let sequence ← row.getObjValAs? Nat "seq"
  let causes ← row.getObjValAs? (List Nat) "cause"
  unless causes.all (fun source => 0 < source && source < sequence) do
    throw "canary cause must identify an earlier trace row"
  let evidence ← row.getObjVal? "result"
  let result ← match ← evidence.getObjValAs? String "kind" with
    | "scanned" => pure (CanaryResult.scanned (← evidence.getObjValAs? Bool "plaintext")
        (← evidence.getObjValAs? (Option String) "decrypting_key"))
    | "refused" => pure (.refused (← evidence.getObjValAs? String "class"))
    | kind => throw s!"unknown canary result {kind}"
  return some ⟨sequence, ← row.getObjValAs? String "medium", ← row.getObjValAs? String "canary", result, causes⟩

def traceCanarySamples (input : String) : Except String (List CanarySample) := do
  (← decodeFramedBody input).filterMapM canarySample

private def observed : String := r#"{"kind":"start","version":3,"seed":0}
{"kind":"clock","seq":1,"identity":"node-0","clock":"wall","virtual_micros":5000,"value_micros":-12,"cause":[]}
{"kind":"clock","seq":2,"identity":"node-0","clock":"monotonic","virtual_micros":5000,"value_micros":4000,"cause":[]}
{"kind":"key","seq":3,"identity":"node-0","database":7,"key":"generation-3","op":{"kind":"destroy"},"result":{"kind":"ok"},"cause":[]}
{"kind":"canary","seq":4,"medium":"keeper-1/wal","canary":"row-17","result":{"kind":"scanned","plaintext":false,"decrypting_key":"generation-2"},"cause":[2,3]}
{"kind":"canary","seq":5,"medium":"keeper-2/wal","canary":"row-17","result":{"kind":"refused","class":"rtdb/unavailable"},"cause":[2,3]}
{"kind":"finish","seq":6}"#

#eval show IO Unit from do
  match traceClockSamples observed with
  | .ok samples =>
    unless samples == [⟨1, "node-0", 5000, .wall (-12)⟩, ⟨2, "node-0", 5000, .monotonic 4000⟩] do
      throw (IO.userError "the clock samples changed readings or clock domains")
  | .error reason => throw (IO.userError reason)
  match traceClockSamples (observed.replace "\"value_micros\":4000" "\"value_micros\":-10") with
  | .error _ => pure ()
  | _ => throw (IO.userError "a negative monotonic reading was accepted")

#eval show IO Unit from do
  match traceCanarySamples observed with
  | .ok samples =>
    unless samples == [⟨4, "keeper-1/wal", "row-17", .scanned false (some "generation-2"), [2, 3]⟩,
        ⟨5, "keeper-2/wal", "row-17", .refused "rtdb/unavailable", [2, 3]⟩] do
      throw (IO.userError "the canary scans lost evidence or their cause coordinates")
  | .error reason => throw (IO.userError reason)
  for replacement in ["\"cause\":[2,4]", "\"cause\":[2,5]"] do
    match traceCanarySamples (observed.replace "\"cause\":[2,3]" replacement) with
    | .error "canary cause must identify an earlier trace row" => pure ()
    | _ => throw (IO.userError "a canary scan with a forward or self-referencing cause was accepted")

end RTDB.System.Sim
