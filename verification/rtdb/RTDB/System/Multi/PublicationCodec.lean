import RTDB.System.Multi.PublishedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.ProducedSuffix

open _root_.Logkeeper.Ideal
open NativePublication.Positioned (Section)
open CheckpointMaterial (Encoding)

/-- The encoder sees the reserved position and the preceding record.
Position distinguishes emissions in one history.
It does not authenticate a payload or invert a fixed-width digest. -/
structure Codec (R : Type) where
  putTable : Nat → R → Nat → Repr.Catalog.Publication → R
  putSection : Nat → R → Section → R
  putCut : Nat → R → Nat → BatchSeal (List R) → R
  position : R → Option Nat
  table_pos : ∀ n prev t p, position (putTable n prev t p) = some n
  section_pos : ∀ n prev s, position (putSection n prev s) = some n
  cut_pos : ∀ n prev tx «seal», position (putCut n prev tx «seal») = some n

inductive Control (R : Type) where
  | table (entry : Nat × Repr.Catalog.Publication)
  | sectionAt (s : Section)
  | cut (tip : Nat × BatchSeal (List R))

variable {R : Type}

def Codec.emit (c : Codec R) (n : Nat) (prev : R) : Control R → R
  | .table e => c.putTable n prev e.1 e.2
  | .sectionAt s => c.putSection n prev s
  | .cut e => c.putCut n prev e.1 e.2

theorem Codec.position_emit (c : Codec R) (n : Nat) (prev : R) (body : Control R) :
    c.position (c.emit n prev body) = some n := by
  cases body with
  | table e => exact c.table_pos n prev e.1 e.2
  | sectionAt s => exact c.section_pos n prev s
  | cut e => exact c.cut_pos n prev e.1 e.2

/-- Owner evidence is scoped to one production trace.
Compare the entire emitted record before exposing its retained section.
This relation does not reconstruct the trace from a cold log. -/
noncomputable def Codec.read (c : Codec R) (owner : Nat → Option (R × Control R))
    (record : R) : Option (Control R) := by
  classical
  exact do
    let n ← c.position record
    let (prev, body) ← owner n
    if record = c.emit n prev body then some body else none

theorem Codec.read_emit (c : Codec R) (owner : Nat → Option (R × Control R))
    (n : Nat) (prev : R) (body : Control R) (atSlot : owner n = some (prev, body)) :
    c.read owner (c.emit n prev body) = some body := by
  simp [Codec.read, c.position_emit, atSlot]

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
