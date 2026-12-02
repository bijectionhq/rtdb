import RTDB.Recovery.Install

namespace RTDB.Recovery.Successor

open RTDB.Recovery.Install

def genesis {applyEntry : S → E → S} {init : S} (predecessor : VerifiedCut applyEntry init) : S :=
  install predecessor

theorem successor_exact {applyEntry : S → E → S} {init : S}
    (cut : VerifiedCut applyEntry init) (rest : List E) (count : Nat) :
    (rest.take count).foldl applyEntry (genesis cut) =
      ((cut.source.take cut.target) ++ rest.take count).foldl applyEntry init := by
  rw [genesis, install_exact, List.foldl_append]

end RTDB.Recovery.Successor
