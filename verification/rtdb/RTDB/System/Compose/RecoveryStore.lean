import RTDB.System.Compose.Deployment
import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.HistoryReclamation

/-!
The recovery store read off the deployment's object store.

`Multi.RecoveredImage.Store` is what checkpoint recovery reads: catalog pages by digest and a root object by its
reference. In the deployment (`Compose.State.store`, `Resources.Store`) both are bytes under an object key. `Reading`
says where each lives and how its bytes decode; `Reading.store` is then the `RecoveredImage.Store` of an object store.

* A root object lives at production's placement `HistoryReclamation.rootPlacement space` (`catalog::root_name`: the
  catalog space of the database and `TOP_PAGE_SEQ + through`, no digest), so the key of a reference is fixed by its
  database and cut.
* Pages live under `pageKey` of their digest.
* The decoders are `RootObject::decode` (with the shared verified `is_encoding`) and the catalog page codec; they are
  parameters here, exactly as in `NativeOpening.Codecs`.
* The root register is the unit store's tagged register, not an object, so it is carried as is.

`stored_root` and `stored_pages` are the owed lemma: after the object step that stores a checkpoint's root object (or
its pages), the recovery store reads exactly what those bytes decode to, and every other step that touches another key
leaves the read unchanged (`root_other_key`). This is what lets a `Database.Checkpoint` built over `Reading.store`
speak about the deployment's own objects rather than a free store.
-/

set_option autoImplicit false

namespace RTDB.System.Compose

open Multi.RecoveredImage
open _root_.Logkeeper.Composition (RootRef)

/-- Where the recovery store's objects live in the object store, and how their bytes decode. -/
structure Reading (A D : Type) where
  space : Nat → Core.Incarnation
  pageKey : D → ObjectKey
  decodePages : ByteArray → Option (Pages A)
  decodeRoot : RootRef Nat D → ByteArray → Option (Returned D)
  digest : Pages A → D
  hash : Header D → D
  noRoot : D
  policy : _root_.Logkeeper.Composition.RootPolicy Nat D
  register : Nat → Nat → Register D
  validHeader : Header D → Prop
  validPages : Pages A → Prop

variable {A D : Type}

/-- The object key of a root reference: production's placement of its database and cut. -/
def Reading.rootKey (r : Reading A D) (ref : RootRef Nat D) : ObjectKey :=
  Multi.HistoryReclamation.rootPlacement r.space ref.db ref.through ref.root

/-- The recovery store an object store holds under a reading. -/
def Reading.store (r : Reading A D) (objects : ObjectKey → Option ByteArray) : Store A D where
  digest := r.digest
  hash := r.hash
  noRoot := r.noRoot
  pages d := (objects (r.pageKey d)).bind r.decodePages
  lookup ref := (objects (r.rootKey ref)).bind (r.decodeRoot ref)
  policy := r.policy
  register := r.register
  validHeader := r.validHeader
  validPages := r.validPages

/-- The recovery store of a deployment state. -/
def State.recoveryStore {Value : Type} {backend : Backend Value} (r : Reading A D) (s : State backend) : Store A D :=
  r.store s.store.objects

/-- The root a reference reads is the decoding of the bytes at its placement. -/
theorem Reading.lookup_iff (r : Reading A D) (objects : ObjectKey → Option ByteArray) (ref : RootRef Nat D)
    (returned : Returned D) :
    (r.store objects).lookup ref = some returned ↔
      ∃ bytes, objects (r.rootKey ref) = some bytes ∧ r.decodeRoot ref bytes = some returned := by
  simp [Reading.store, Option.bind_eq_some_iff]

/-- The owed lemma, root half: the object step that stores a checkpoint's root object at its placement makes the
recovery store read exactly what those bytes decode to. -/
theorem stored_root {before after : Store} {ref : RootRef Nat D} {bytes : ByteArray} (r : Reading A D)
    (step : Store.Next before (.put (r.rootKey ref) bytes true) after) :
    (r.store after.objects).lookup ref = r.decodeRoot ref bytes := by
  cases step
  simp [Reading.store, update_at]

/-- The owed lemma, page half: storing a page set under its digest's key makes the recovery store read its
decoding. -/
theorem stored_pages {before after : Store} {d : D} {bytes : ByteArray} (r : Reading A D)
    (step : Store.Next before (.put (r.pageKey d) bytes true) after) :
    (r.store after.objects).pages d = r.decodePages bytes := by
  cases step
  simp [Reading.store, update_at]

/-- A put that finds the object already stored changes nothing the recovery store reads. -/
theorem existing_put {before after : Store} {key : ObjectKey} {bytes : ByteArray} (r : Reading A D)
    (step : Store.Next before (.put key bytes false) after) : r.store after.objects = r.store before.objects := by
  cases step
  rfl

/-- An object step on another key leaves the root a reference reads unchanged. -/
theorem root_other_key {before after : Store} {action : Store.Action} {ref : RootRef Nat D} (r : Reading A D)
    (step : Store.Next before action after) (other : r.rootKey ref ≠ action.key) :
    (r.store after.objects).lookup ref = (r.store before.objects).lookup ref := by
  simp only [Reading.store, step.other_key other]

/-- Two references read one object only at one database and cut (production's placement is injective there), so a
root stored for one checkpoint is never read for a checkpoint at another cut. -/
theorem rootKey_same_cut (r : Reading A D) (inj : Function.Injective r.space) {ref ref' : RootRef Nat D}
    (same : r.rootKey ref = r.rootKey ref') : ref.db = ref'.db ∧ ref.through = ref'.through :=
  Multi.HistoryReclamation.rootPlacement_injective inj same

/-- Fault control: deleting a root object leaves the recovery store with nothing to read for its reference. -/
theorem deleted_root_unread {before after : Store} {ref : RootRef Nat D} (r : Reading A D)
    (step : Store.Next before (.delete (r.rootKey ref)) after) :
    (r.store after.objects).lookup ref = none := by
  simp [Reading.store, step.deleted]

end RTDB.System.Compose
