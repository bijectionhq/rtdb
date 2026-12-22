import RTDB.Recovery.ProtoRecord

set_option autoImplicit false

/-! The catalog and filter that open a fork, and the pin that its parent holds for it.

The records of `contracts/records/fork_lineage.json`. -/

namespace RTDB.Recovery.ForkLineage

open RTDB.Recovery
open RTDB.Recovery.ProtoRecord (Blob Fixed Number Row Signed Slot blob fixed number signed)

structure ForkCatalog where
  through : Number
  root : Fixed 32
  capTime : Option Signed
  deriving DecidableEq

namespace ForkCatalog

abbrev kinds : List Slot := [.needed 8 number, .needed 18 (fixed 32), .optional 24 signed]

theorem ascending : ProtoRecord.Ascending kinds := by decide

def row (v : ForkCatalog) : Row kinds := (v.through, v.root, v.capTime, ())

def ofRow (r : Number × Fixed 32 × Option Signed × Unit) : ForkCatalog :=
  ⟨r.1, r.2.1, r.2.2.1⟩

def image (v : ForkCatalog) : List Nat := ProtoRecord.image kinds v.row

def decode (bytes : List Nat) : Option ForkCatalog := (ProtoRecord.decode kinds bytes).map ofRow

/-- The decoder accepts exactly the bytes of a record, and gives back that record. -/
theorem decode_iff (bytes : List Nat) (v : ForkCatalog) : decode bytes = some v ↔ image v = bytes :=
  ProtoRecord.mapped_iff ascending row ofRow (fun _ => rfl) (fun _ => rfl) bytes v

theorem image_injective (v w : ForkCatalog) (same : image v = image w) : v = w :=
  ProtoRecord.injective_of_decode decode_iff v w same

end ForkCatalog

structure ForkFilterOpening where
  salt : Fixed 32
  filter : Blob
  deriving DecidableEq

namespace ForkFilterOpening

abbrev kinds : List Slot := [.needed 10 (fixed 32), .needed 18 blob]

theorem ascending : ProtoRecord.Ascending kinds := by decide

def row (v : ForkFilterOpening) : Row kinds := (v.salt, v.filter, ())

def ofRow (r : Fixed 32 × Blob × Unit) : ForkFilterOpening :=
  ⟨r.1, r.2.1⟩

def image (v : ForkFilterOpening) : List Nat := ProtoRecord.image kinds v.row

def decode (bytes : List Nat) : Option ForkFilterOpening := (ProtoRecord.decode kinds bytes).map ofRow

/-- The decoder accepts exactly the bytes of a record, and gives back that record. -/
theorem decode_iff (bytes : List Nat) (v : ForkFilterOpening) : decode bytes = some v ↔ image v = bytes :=
  ProtoRecord.mapped_iff ascending row ofRow (fun _ => rfl) (fun _ => rfl) bytes v

theorem image_injective (v w : ForkFilterOpening) (same : image v = image w) : v = w :=
  ProtoRecord.injective_of_decode decode_iff v w same

end ForkFilterOpening

structure ForkPinned where
  child : Fixed 16
  «at» : Number
  root : Fixed 32
  deriving DecidableEq

namespace ForkPinned

abbrev kinds : List Slot := [.needed 10 (fixed 16), .needed 16 number, .needed 26 (fixed 32)]

theorem ascending : ProtoRecord.Ascending kinds := by decide

def row (v : ForkPinned) : Row kinds := (v.child, v.«at», v.root, ())

def ofRow (r : Fixed 16 × Number × Fixed 32 × Unit) : ForkPinned :=
  ⟨r.1, r.2.1, r.2.2.1⟩

def image (v : ForkPinned) : List Nat := ProtoRecord.image kinds v.row

def decode (bytes : List Nat) : Option ForkPinned := (ProtoRecord.decode kinds bytes).map ofRow

/-- The decoder accepts exactly the bytes of a record, and gives back that record. -/
theorem decode_iff (bytes : List Nat) (v : ForkPinned) : decode bytes = some v ↔ image v = bytes :=
  ProtoRecord.mapped_iff ascending row ofRow (fun _ => rfl) (fun _ => rfl) bytes v

theorem image_injective (v w : ForkPinned) (same : image v = image w) : v = w :=
  ProtoRecord.injective_of_decode decode_iff v w same

end ForkPinned

structure ForkReleased where
  child : Fixed 16
  deriving DecidableEq

namespace ForkReleased

abbrev kinds : List Slot := [.needed 10 (fixed 16)]

theorem ascending : ProtoRecord.Ascending kinds := by decide

def row (v : ForkReleased) : Row kinds := (v.child, ())

def ofRow (r : Fixed 16 × Unit) : ForkReleased :=
  ⟨r.1⟩

def image (v : ForkReleased) : List Nat := ProtoRecord.image kinds v.row

def decode (bytes : List Nat) : Option ForkReleased := (ProtoRecord.decode kinds bytes).map ofRow

/-- The decoder accepts exactly the bytes of a record, and gives back that record. -/
theorem decode_iff (bytes : List Nat) (v : ForkReleased) : decode bytes = some v ↔ image v = bytes :=
  ProtoRecord.mapped_iff ascending row ofRow (fun _ => rfl) (fun _ => rfl) bytes v

theorem image_injective (v w : ForkReleased) (same : image v = image w) : v = w :=
  ProtoRecord.injective_of_decode decode_iff v w same

end ForkReleased

structure ForkMaterialized where
  «at» : Number
  deriving DecidableEq

namespace ForkMaterialized

abbrev kinds : List Slot := [.needed 8 number]

theorem ascending : ProtoRecord.Ascending kinds := by decide

def row (v : ForkMaterialized) : Row kinds := (v.«at», ())

def ofRow (r : Number × Unit) : ForkMaterialized :=
  ⟨r.1⟩

def image (v : ForkMaterialized) : List Nat := ProtoRecord.image kinds v.row

def decode (bytes : List Nat) : Option ForkMaterialized := (ProtoRecord.decode kinds bytes).map ofRow

/-- The decoder accepts exactly the bytes of a record, and gives back that record. -/
theorem decode_iff (bytes : List Nat) (v : ForkMaterialized) : decode bytes = some v ↔ image v = bytes :=
  ProtoRecord.mapped_iff ascending row ofRow (fun _ => rfl) (fun _ => rfl) bytes v

theorem image_injective (v w : ForkMaterialized) (same : image v = image w) : v = w :=
  ProtoRecord.injective_of_decode decode_iff v w same

end ForkMaterialized

end RTDB.Recovery.ForkLineage
