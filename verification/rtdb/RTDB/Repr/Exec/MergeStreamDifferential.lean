import RTDB.Repr.Exec
import RTDB.Repr.Exec.MergeStream

def main (args : List String) : IO UInt32 :=
  RTDB.Repr.Exec.emitFixture 16 (fun count => RTDB.Repr.Exec.MergeStream.fixture count) args
