import RTDB.Reclaim.Trace
import RTDB.Reclaim.Native

def main : List String → IO UInt32
  | ["--native", path] => do
    match RTDB.Reclaim.Native.check (← IO.FS.readFile path) with
    | .ok ledgers =>
      IO.println s!"Checked {ledgers} reclamation ledgers"
      pure 0
    | .error problem =>
      IO.eprintln problem
      pure 1
  | [path] => RTDB.Reclaim.Exec.Observations.checkFile path
  | _ => do
    IO.eprintln "usage: lake env lean --run ../../rust/crates/reclaim/qualification/TraceMain.lean [--native] TRACE.jsonl"
    pure 2
