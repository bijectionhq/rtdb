import RTDB.Reclaim.Trace
import RTDB.Reclaim.Native
import RTDB.Reclaim.NativeRepair

private def usage : IO UInt32 := do
  let command := "lake env lean --run ../../rust/crates/reclaim/qualification/TraceMain.lean"
  IO.eprintln s!"usage: {command} [--native] TRACE.jsonl\n       {command} --repair-join TRACE.jsonl [TRACE.jsonl ...]"
  pure 2

def main : List String → IO UInt32
  | ["--native", path] => do
    match RTDB.Reclaim.Native.check (← IO.FS.readFile path) with
    | .ok ledgers =>
      IO.println s!"Checked {ledgers} reclamation ledgers"
      pure 0
    | .error problem =>
      IO.eprintln problem
      pure 1
  | "--repair-join" :: first :: rest => do
    let captures ← (first :: rest).mapM (fun (path : String) => IO.FS.readFile path)
    match RTDB.Reclaim.NativeRepair.check captures with
    | .ok 0 =>
      IO.eprintln "no verified repair or replay observations"
      pure 1
    | .ok joined =>
      IO.println s!"Checked {joined} repair inventory joins"
      pure 0
    | .error problem =>
      IO.eprintln problem
      pure 1
  | ["--repair-join"] => usage
  | ["--native"] => usage
  | [path] => RTDB.Reclaim.Exec.Observations.checkFile path
  | _ => usage
