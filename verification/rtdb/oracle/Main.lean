import Lean.Data.Json
import RTDB.Erase.Exec
import RTDB.Log.Kafka
import RTDB.Reclaim.Exec
import RTDB.Recovery.Oracle
import RTDB.Repr.Exec
import RTDB.Repr.Exec.MergeKeys
import RTDB.Repr.Exec.MergeStream
import RTDB.Trace.Temporal
import RTDB.Writer.Replay

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Oracle

open Lean
open RTDB.Log.Kafka

structure Fixture where
  area : String
  path : System.FilePath
  generate : Unit → Except String String

def kafkaSlot (record : Record Nat) : Json :=
  match record with
  | .sequenced term sequence payload =>
    Json.mkObj [("kind", toJson "sequenced"), ("term", toJson term),
      ("sequence", toJson sequence), ("payload", toJson payload)]
  | .barrier seen =>
    Json.mkObj [("kind", toJson "barrier"), ("term", toJson seen)]

def kafkaCase (name : String) (records : List (Record Nat)) : Json :=
  Json.mkObj [("name", toJson name), ("records", Json.arr (records.map kafkaSlot).toArray),
    ("committed", toJson (committed records))]

def selftest : Fixture :=
  let cases := [
    kafkaCase "empty" [],
    kafkaCase "stale after claim"
      [.sequenced 1 0 11, .sequenced 2 0 21, .sequenced 1 1 12, .sequenced 2 1 22],
    kafkaCase "gap voids the term"
      [.sequenced 1 0 11, .sequenced 1 2 13, .sequenced 1 1 12, .sequenced 2 0 21],
    kafkaCase "barriers preserve the writer sequence"
      [.sequenced 1 0 11, .barrier 9, .barrier 0, .sequenced 1 1 12]]
  ⟨"selftest", "oracle/selftest.jsonl", fun _ => .ok (String.join (cases.map fun row => row.compress ++ "\n"))⟩

def fixtures : List Fixture :=
  [selftest,
   ⟨"catalog_publish", "RTDB/Repr/fixtures/catalog.tsv", fun _ => .ok RTDB.Repr.Exec.catalogFixture⟩,
   ⟨"compaction_heap", "RTDB/Repr/fixtures/merge-key.tsv", fun _ => .ok RTDB.Repr.Exec.MergeKeys.fixture⟩,
   ⟨"compaction_step", "RTDB/Repr/fixtures/merge-stream.tsv", fun _ => .ok RTDB.Repr.Exec.MergeStream.fixture⟩,
   ⟨"erase", "link/areas/erase_kernel/fixtures.tsv", fun _ => .ok RTDB.Erase.Exec.emit⟩,
   ⟨"fold", "../../rust/crates/fold/tests/fixtures/fold.json", fun _ => .ok RTDB.Recovery.Oracle.fixture⟩,
   ⟨"reclaim", "../../rust/crates/reclaim/tests/fixtures/reclaim.tsv", fun _ => .ok RTDB.Reclaim.Exec.fixtures⟩,
   ⟨"temporal", "../traces/temporal.tsv", fun _ => RTDB.Trace.Temporal.fixture⟩,
   ⟨"writer_session", "../../rust/crates/tenure/tests/replay.txt", fun _ => .ok RTDB.TenureReplay.fixture⟩]

def emit (path : System.FilePath) (contents : String) : IO Unit := do
  let temporary := path.addExtension s!"{← IO.Process.getPID}.tmp"
  try
    IO.FS.writeFile temporary contents
    IO.FS.rename temporary path
  finally
    if ← temporary.pathExists then
      IO.FS.removeFile temporary

end RTDB.Oracle

def main (args : List String) : IO UInt32 := do
  match args with
  | ["--emit", area] =>
    match RTDB.Oracle.fixtures.find? (fun fixture => fixture.area == area) with
    | some fixture =>
      match fixture.generate () with
      | .ok contents =>
        RTDB.Oracle.emit fixture.path contents
        pure 0
      | .error reason =>
        IO.eprintln s!"Oracle area {area}: {reason}"
        pure 1
    | none =>
      IO.eprintln s!"Unknown oracle area: {area}"
      pure 2
  | _ =>
    IO.eprintln "Usage: rtdb-oracle --emit <area>"
    pure 2
