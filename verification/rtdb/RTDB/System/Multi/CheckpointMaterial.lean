import RTDB.Repr.Catalog.Pages
import RTDB.System.Multi.RecoveredImage
import RTDB.Writer.RootLife

set_option autoImplicit false

namespace RTDB.System.Multi.CheckpointMaterial

open RTDB.Core.Resolve
open RTDB.Repr.Catalog (File)
open RTDB.Repr.Catalog.Pages
open RTDB.System.Multi.RecoveredImage (Chunk Image Header events writePages)

abbrev Tree := Catalog (Nat × Nat) Nat Nat Nat Nat File
abbrev Encoding := Codecs (Nat × Nat) Nat Nat Nat Nat File Nat

/-- One packed table in this projection. Page names are in the catalog space,
separate from file names. The scalar is the last data version, not the log cut. -/
def tree (db through table : Nat) (f : File) : Tree :=
  ⟨(db, through), [⟨(table, f.last), 0, [⟨0, 1, f⟩]⟩]⟩

def tables (t : Tree) := t.tables.map fun slot => slot.key.1

def required (t : Tree) := t.tables.flatMap fun slot => slot.value.map Entry.value

def identity (hash : Bytes → Nat) (enc : Encoding) (t : Tree) : Writer.RootLife.RootId :=
  ⟨t.metadata.2, rootDigest hash enc t⟩

/-- The mask is the observed last masking position clipped at the frozen physical tip.
The ordinary, unforked flush carries neither a parent pin nor inherited debt.
The certificate still binds the whole encoded object separately. -/
def frozen (hash : Bytes → Nat) (enc : Encoding) (t : Tree) (lastMasking : Nat) : Header Nat :=
  ⟨t.metadata.2, t.metadata.2 + HistoryA.basis.offset, min lastMasking t.metadata.2, (identity hash enc t).digest, []⟩

/-- Whole-tail output in the single-table projection. The publication
at physical 13 has logical version 53 and freezes data through 48.
This projects away the intermediate file layout of the boundary flush. -/
def output (f : File) : Repr.Catalog.Publication :=
  ⟨51, [], some ⟨0, f.last⟩, [f], none, none⟩

def hot (f : File) := Repr.Catalog.applyPublication {} 53 (output f)

theorem admitted (f : File) (last : f.last = 48) :
    Repr.Catalog.publish {} 53 (output f) = (hot f, .applied) := by
  have ok : Repr.Catalog.decide {} 53 (output f) = .applied := by
    unfold output
    rw [last]
    rfl
  unfold Repr.Catalog.publish
  rw [ok]
  rfl

/-- A proof-side view of the one-file output, independent of any register.
Its receipt directory is richer than the comparison rows kept on media. -/
def image {V A : Type} (f : File) (xs : List (Chunk V A)) : Image A :=
  ⟨⟨⟨hot f, []⟩, [], []⟩,
    Retained.project (events xs)⟩

theorem closure {V A : Type} (xs : List (Chunk V A)) (db : Nat) (f : File)
    (hash : Bytes → Nat) (enc : Encoding) (mark : Nat) (objects : Repr.Catalog.Cold.Objects) :
    let t := tree db 11 1 f
    let h := frozen hash enc t mark
    let s := image f xs
    (identity hash enc t).through = 11 ∧ tables t = [1] ∧
    HistoryA.basis.version h.through = some h.frontier ∧ h.mask ≤ h.through ∧
    h.owed = s.material.owed ∧ s.material.pins = [] ∧
    restore hash enc h.catalog (checkpointPages hash enc t) = some t ∧
    required t = (writePages s).catalog.1.live ∧
    ∀ g, g ∈ required t ↔ Repr.Catalog.Cold.reachable objects s.material.catalog g := by
  intro t h s
  refine ⟨rfl, rfl, rfl, Nat.min_le_right _ _, rfl, rfl, pages_roundtrip hash enc t, rfl, ?_⟩
  intro g
  change g ∈ [f] ↔ g ∈ [f] ∨ ∃ key runs, (key, runs) ∈ ([] : List Repr.Catalog.Cold.Summary) ∧
    objects key = some runs ∧ g ∈ runs
  simp

/-- A held sketch can remain unreadable. The only required file in the
packed layout is still selected, even when its bytes are unavailable. -/
theorem held_sketch (db through table : Nat) (f : File) (sketch : Nat × Nat)
    (held : Option Bytes) (files : Nat → Option Bytes) (missing : files f.name = none) :
    reconcileUnsealedSketch sketch.1 held sketch none = some (some sketch) ∧
    (required (tree db through table f)).mapM (fun ref => files ref.name) = none := by
  refine ⟨an_unreadable_sketch_page_keeps_its_announced_sealed_reference sketch held, ?_⟩
  change [f].mapM (fun ref => files ref.name) = none
  simp [missing]

#print axioms admitted
#print axioms closure
#print axioms held_sketch

end RTDB.System.Multi.CheckpointMaterial
