import RTDB.Repr.Exec

def main (args : List String) : IO UInt32 :=
  RTDB.Repr.Exec.emitFixture 8 (fun count => RTDB.Repr.Exec.catalogFixture count) args
