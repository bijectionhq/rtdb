import Lean.Data.Json
import RTDB.Reclaim.Exec

namespace RTDB.Reclaim.Exec.Observations

open Lean (FromJson Json fromJson?)

private instance : FromJson RTDB.Core.Digest where
  fromJson? value := do
    let bytes : Array Nat ← fromJson? value
    unless bytes.all (· < 256) do throw "digest contains a value outside one byte"
    if length : bytes.size = 32 then
      pure ⟨bytes.map UInt8.ofNat, by simpa using length⟩
    else
      throw "digest must contain 32 bytes"

deriving instance FromJson for RTDB.Core.Incarnation, RTDB.Core.Coord, RTDB.Core.Src,
  RTDB.Core.Intake, RTDB.Core.Cut, RTDB.Core.ObjectName, RTDB.Core.KeyName,
  RTDB.Core.Name, GrantReceipt, Event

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
