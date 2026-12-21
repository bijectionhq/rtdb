import RTDB.System.Multi.PublishedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.ProducedSuffix

open _root_.Logkeeper.Ideal
open NativePublication.Positioned (Section)
open CheckpointMaterial (Encoding)

/-- The encoder sees the reserved position and the preceding record.
The readers see only the stored record.
These are left inverses on emitted controls, with no totality requirement on reads. -/
structure Codec (R : Type) where
  putTable : Nat → R → Nat → Repr.Catalog.Publication → R
  putSection : Nat → R → Section → R
  putCut : Nat → R → Nat → BatchSeal (List R) → R
  readTable : R → Option (Nat × Repr.Catalog.Publication)
  sectionAt : R → Option Section
  own : R → Option (Nat × BatchSeal (List R))
  read_putTable : ∀ n prev t p, readTable (putTable n prev t p) = some (t, p)
  read_putSection : ∀ n prev s, sectionAt (putSection n prev s) = some s
  read_putCut : ∀ n prev tx seal, own (putCut n prev tx seal) = some (tx, seal)

/-- A catalog name and the digest of the complete object have distinct domains.
The ordinary masking bound remains a property of the frozen image. -/
structure Material (R : Type) where
  db : Nat
  oldDigest : Nat
  fileDigest : Nat
  mark : Nat
  maskingBase : Nat
  observed : maskingBase ≤ mark
  bounded : maskingBase ≤ 11
  hash : Repr.Catalog.Pages.Bytes → Nat
  enc : Encoding
  tag : Nat → List R
  project : List R → Nat
  roundtrip : ∀ n, project (tag n) = n
  digest : RecoveredImage.Header (List R) → List R

end RTDB.System.Multi.ProducedSuffix
