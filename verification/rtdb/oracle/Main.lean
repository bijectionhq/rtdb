import RTDB.Erase.Exec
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

structure Fixture where
  area : String
  path : System.FilePath
  generate : Unit → Except String String

def fixtures : List Fixture :=
  [⟨"catalog_publish", "RTDB/Repr/fixtures/catalog.tsv", fun _ => .ok RTDB.Repr.Exec.catalogFixture⟩,
   ⟨"compaction_heap", "RTDB/Repr/fixtures/merge-key.tsv", fun _ => .ok RTDB.Repr.Exec.MergeKeys.fixture⟩,
   ⟨"compaction_step", "RTDB/Repr/fixtures/merge-stream.tsv", fun _ => .ok RTDB.Repr.Exec.MergeStream.fixture⟩,
   ⟨"erase", "link/areas/erase_kernel/fixtures.tsv", fun _ => .ok RTDB.Erase.Exec.emit⟩,
   ⟨"fold", "../../rust/crates/fold-core/tests/fixtures/fold.json", fun _ => .ok RTDB.Recovery.Oracle.fixture⟩,
   ⟨"temporal", "../traces/temporal.tsv", fun _ => RTDB.Trace.Temporal.fixture⟩]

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
