import Lean.Data.Json
import RTDB.Reclaim.Exec

namespace RTDB.Reclaim.Exec.Observations

open Lean (FromJson Json fromJson?)

deriving instance FromJson for Src, Name, GrantReceipt, Event

def check (input : String) : Except String State := do
  let mut state : State := {}
  let mut observed := false
  for (line, offset) in (input.splitOn "\n").zipIdx do
    unless line.trimAscii.isEmpty do
      let context := fun problem => s!"observation {offset + 1}: {problem}"
      let event : Event ← ((Json.parse line).bind fromJson?).mapError context
      let some next := step state event
        | throw (context s!"refused {repr event}")
      state := next
      observed := true
  if observed then pure state else throw "empty reclamation observation stream"

def checkFile (path : System.FilePath) : IO UInt32 := do
  match check (← IO.FS.readFile path) with
  | .ok _ => pure 0
  | .error problem =>
    IO.eprintln problem
    pure 1

end RTDB.Reclaim.Exec.Observations
