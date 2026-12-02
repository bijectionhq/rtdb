import RTDB.Recovery.Trace
import RTDB.Recovery.TraceLegacy

open Lean

def main (args : List String) : IO Unit := do
  let [path] := args | throw (IO.userError "expected one recovery trace path")
  let input ← IO.FS.readFile path
  match (Json.parse input).bind (fromJson? : Json → Except String RTDB.Recovery.TraceLegacy.Trace) with
  | .ok legacy =>
    match RTDB.Recovery.TraceLegacy.verify legacy with
    | .error reason => throw (IO.userError reason)
    | .ok () => IO.println "accepted recovery and trim trace"
  | .error _ => RTDB.Recovery.Trace.run input
