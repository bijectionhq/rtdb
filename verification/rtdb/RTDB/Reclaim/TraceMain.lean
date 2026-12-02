import RTDB.Reclaim.Trace

def main : List String → IO UInt32
  | [path] => RTDB.Reclaim.Exec.Observations.checkFile path
  | _ => do
    IO.eprintln "usage: lean --run RTDB/Reclaim/TraceMain.lean TRACE.jsonl"
    pure 2
