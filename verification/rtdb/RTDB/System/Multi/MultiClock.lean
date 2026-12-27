import RTDB.System.Multi.FrozenClock
import RTDB.System.Multi.MultiRoot

set_option autoImplicit false

namespace RTDB.System.Multi.MultiRoot

open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootRef)
open RTDB.Repr.Catalog.Pages

variable {R : Type} (r : ProducedSuffix.L0 R) [DecidableEq R]
  (pending : List (UploadedSuccessor.Upload R)) (keys : List (RootRef Nat (List R)))
  (policy : RootPolicy Nat (List R)) (noRoot : List R)

/-- At the clock observer the two file ranges and the successful opening
are both consequences of the supplied records and custody. -/
theorem clock (codec : Codec FrozenClock.Clock)
    (admits : policy.admits r.material.db (candidate r).evidence 11 («seal» r).chain)
    (named : r.material.digest (written r) ≠ noRoot) (received : (candidate r).ref ∈ keys)
    (lineage floor : Nat) (held : floor ≤ 11)
    (trees : Nat → Option (CheckpointPages Nat)) (objects : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (pages : trees lineage = some (checkpointPages r.material.hash r.material.enc (catalog r)))
    (old : r.material.oldDigest = r.material.hash (codec.encode FrozenClock.first))
    (fresh : r.material.fileDigest = r.material.hash (codec.encode FrozenClock.second))
    (first : objects lineage 1 = some (codec.encode FrozenClock.first))
    (second : objects lineage 2 = some (codec.encode FrozenClock.second))
    (direct : ∀ f ∈ CheckpointMaterial.required (catalog r),
      Repr.Catalog.Cold.follow (access lineage) r.material.db 0 f = .opened f) :
    TwoFile.openFiles Prod.fst (RootOpening.selected (disk r pending keys) (candidate r).ref
      (RootOpening.directRead (access lineage) r.material.db
        (RootOpening.fromRegister r.material.project r.material.hash r.material.enc codec.decode
          r.material.db 11 (base r).mask floor (winner r) (trees lineage) (objects lineage)))) =
      some (⟨none, [], FrozenPredecessor.afterB.live⟩ : FrozenClock.Clock) :=
  (FrozenClock.replay r (opened r pending keys policy noRoot codec FrozenClock.first
    FrozenClock.second admits named received lineage floor held trees objects access pages old fresh
    first second direct)).2

#print axioms clock

end RTDB.System.Multi.MultiRoot
