import RTDB.System.Multi.FrozenClock
import RTDB.System.Multi.RewriteRetention

set_option autoImplicit false

namespace RTDB.System.Multi.GuardedClock

open _root_.Logkeeper.Composition
open RTDB.Repr.Catalog (File)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial (Tree Encoding required predecessor boundaryOutput)
open TableCommit (tailFile tailRecord l0Hot Scope Receipt)
open ExplicitCompaction (job file after)
open FrozenClock (Clock first second)
open RootOpening
open RecoveredImage (Header)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

def payload : Clock := TwoFile.combine first second

def output (hash : Bytes → Nat) (codec : Codec Clock) : File :=
  file (hash (codec.encode payload))

def root (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock) : Tree :=
  CheckpointMaterial.tree db 18 1 (output hash codec)

theorem required_eq (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock) :
    required (root db hash codec) = [output hash codec] := rfl

/-- The selected hot-only image has no cold summaries.
The old root still needs both inputs at its own catalog version. -/
theorem closure (db old tail : Nat) (hash : Bytes → Nat) (codec : Codec Clock)
    (objects : Repr.Catalog.Cold.Objects) :
    let d := hash (codec.encode payload)
    let cat := after old tail d
    let t := root db hash codec
    required t = cat.live ∧ cat.flushed = 48 ∧
    (∀ f, f ∈ required t ↔ Repr.Catalog.Cold.reachable objects ⟨cat, []⟩ f) ∧
    (∀ f ∈ required (MultiCatalog.tree db old tail),
      Reclaim.Compaction.HasFileAt cat 53 f ∧ f ∉ required t) := by
  intro d cat t
  refine ⟨rfl, rfl, ?_, (RewriteRefinement.held old tail d).2.2.2.2⟩
  intro f
  change f ∈ [file d] ↔ f ∈ [file d] ∨
    ∃ k runs, (k, runs) ∈ ([] : List Repr.Catalog.Cold.Summary) ∧ objects k = some runs ∧ f ∈ runs
  simp

/-- Dropping index 36 keeps exactly the original top and its digest.
The leaf reference to 37 cannot be reconstructed from the file store. -/
theorem missing_index (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock) (enc : Encoding) :
    let t := root db hash codec
    let pages := checkpointPages hash enc t
    restore hash enc (rootDigest hash enc t) pages = some t ∧
    restore hash enc (rootDigest hash enc t) { pages with tables := [] } = none := by
  intro t pages
  refine ⟨pages_roundtrip hash enc t, ?_⟩
  simp only [restore, rootDigest, pages, checkpointPages, ne_eq, not_true_eq_false, ite_false,
    enc.top.decode_encode, Option.bind_some]
  rfl

end

end RTDB.System.Multi.GuardedClock
