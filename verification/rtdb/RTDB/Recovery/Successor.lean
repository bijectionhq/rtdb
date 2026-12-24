import RTDB.Recovery.Install

namespace RTDB.Recovery.Successor

open RTDB.Recovery.Install
open _root_.Logkeeper.Recovery (Resumable)

def genesis {log : Resumable E S} (predecessor : VerifiedCut log) : S :=
  install predecessor

/-- The successor's records replayed onto its genesis stand for the predecessor's log and those records. -/
theorem successor_covers {log : Resumable E S} (cut : VerifiedCut log) (rest : List E) (count : Nat) :
    log.Covers ((rest.take count).foldl log.step (genesis cut)) (cut.source.take cut.target ++ rest.take count) :=
  (install_covers cut).replay (rest.take count)

theorem successor_exact {applyEntry : S → E → S} {init : S}
    (cut : VerifiedCut (Resumable.plain init applyEntry)) (rest : List E) (count : Nat) :
    (rest.take count).foldl applyEntry (genesis cut) =
      ((cut.source.take cut.target) ++ rest.take count).foldl applyEntry init :=
  successor_covers cut rest count

end RTDB.Recovery.Successor
