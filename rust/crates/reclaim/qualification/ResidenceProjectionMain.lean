import RTDB.Reclaim.ResidenceProjection

open Lean (Json)
open RTDB.Reclaim.ResidenceProjection (encode project)

def main : List String → IO UInt32
  | [path] => do
    match (Json.parse (← IO.FS.readFile path)).bind project with
    | .ok observations =>
      IO.println (Json.arr (observations.toArray.map encode)).compress
      pure 0
    | .error problem =>
      IO.eprintln problem
      pure 1
  | _ => do
    IO.eprintln "usage: lake env lean --run ../../rust/crates/reclaim/qualification/ResidenceProjectionMain.lean TRACE.json"
    pure 2
