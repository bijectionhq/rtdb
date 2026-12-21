import RTDB.System.Multi.PublicationCodec

set_option autoImplicit false

namespace RTDB.System.Multi.NativeControl

open _root_.Logkeeper.Ideal
open ProducedSuffix (Control Codec)
open RecoveredImage (Command)

abbrev Slot (V : Type) := Option (Core.Framed V)
abbrev Owners (V : Type) := Nat → Option (Slot V × Control (Slot V))

/-- Names in the one-table projection.
The position dictionary is HistoryA's symbolic link convention.
Neither that dictionary nor fileDigest is assumed injective. -/
structure Encoding (V : Type) where
  domain : Core.Incarnation
  table : Nat → Core.TableRef
  fileDigest : Nat → Core.Digest
  time : Nat → Core.Time

def symbolic (V : Type) (domain : Core.Incarnation) (table : Nat → Core.TableRef) :
    Encoding V :=
  ⟨domain, table, HistoryA.digest, fun n => 222 + Int.ofNat n⟩

variable {V A : Type} (e : Encoding V)

def publication (t : Nat) (p : Repr.Catalog.Publication) : Core.Publication :=
  { table := e.table t
    base := p.base
    inputs := p.inputs.map fun name => ⟨e.domain, name⟩
    tail := p.tail.map fun tail => (tail.lower, tail.upper)
    outputs := p.outputs.map fun f => ⟨⟨e.domain, f.name⟩, e.fileDigest f.digest⟩
    dropMarkersBelow := p.dropMarkersBelow
    absorbsErase := p.absorbsErase }

/-- Core has no RootCovered or FlushCut arm.
Use the empty unkeyed carrier accepted by Record.Codec.interpret.
Only the paired singleton section says which control was emitted. -/
def entry (n : Nat) : Control (Slot V) → Core.Entry V
  | .table (t, p) => .publish (publication e t p)
  | .sectionAt _ | .cut _ => .batch ⟨e.time n, [], none, none⟩

def frame (n : Nat) (prev : Slot V) (body : Control (Slot V)) : Core.Framed V :=
  ⟨n, ⟨(prev.map fun f => f.stored.digest).getD (HistoryA.digest 0), none⟩,
    ⟨entry e n body, HistoryA.digest n⟩⟩

def codec : Codec (Slot V) where
  putTable n prev t p := some (frame e n prev (.table (t, p)))
  putSection n prev s := some (frame e n prev (.sectionAt s))
  putCut n prev tx «seal» := some (frame e n prev (.cut (tx, «seal»)))
  position := Option.map Core.Framed.pos
  table_pos _ _ _ _ := rfl
  section_pos _ _ _ := rfl
  cut_pos _ _ _ _ := rfl

theorem putTable_pos (n : Nat) (prev : Slot V) (t : Nat) (p : Repr.Catalog.Publication) :
    ∃ f, (codec e).putTable n prev t p = some f ∧ f.pos = n :=
  ⟨_, rfl, rfl⟩

theorem putSection_pos (n : Nat) (prev : Slot V) (s : NativePublication.Positioned.Section) :
    ∃ f, (codec e).putSection n prev s = some f ∧ f.pos = n :=
  ⟨_, rfl, rfl⟩

theorem putCut_pos (n : Nat) (prev : Slot V) (tx : Nat) («seal» : BatchSeal (List (Slot V))) :
    ∃ f, (codec e).putCut n prev tx «seal» = some f ∧ f.pos = n :=
  ⟨_, rfl, rfl⟩

theorem emit (n : Nat) (prev : Slot V) (body : Control (Slot V)) :
    (codec e).emit n prev body = some (frame e n prev body) := by
  cases body <;> rfl

theorem cut_loss (n tx : Nat) (prev : Slot V) (a b : BatchSeal (List (Slot V)))
    (different : a ≠ b) :
    (codec e).putCut n prev tx a = (codec e).putCut n prev tx b ∧
    ¬ ∃ read : Slot V → Option (Nat × BatchSeal (List (Slot V))),
      read ((codec e).putCut n prev tx a) = some (tx, a) ∧
      read ((codec e).putCut n prev tx b) = some (tx, b) := by
  refine ⟨rfl, ?_⟩
  rintro ⟨read, left, right⟩
  exact different (congrArg Prod.snd (Option.some.inj (left.symm.trans right)))

def effect : Control (Slot V) → Record.Control Command
  | .table (_, p) => .material (.catalog (.publication p))
  | .sectionAt _ | .cut _ => .noop

/-- Only the retained controls of this stream.
Application records need their separate outcome opening. -/
noncomputable def recordCodec (owner : Owners V) : Record.Codec V A Command where
  decode _ f := ((codec e).read owner (some f)).map fun body => .control (effect body)

theorem interpret (owner : Owners V) (n v : Nat) (prev : Slot V) (body : Control (Slot V))
    (owned : owner n = some (prev, body)) :
    (recordCodec (A := A) e owner).interpret v (frame e n prev body) =
      some (.control v (effect body)) := by
  have h := (codec e).read_emit owner n prev body owned
  rw [emit] at h
  unfold Record.Codec.interpret
  simp only [recordCodec, h, Option.map_some]
  cases body with
  | table pair => cases pair; rfl
  | sectionAt _ => rfl
  | cut _ => rfl

theorem malformed (owner : Owners V) (f : Core.Framed V) (prev : Slot V)
    (body : Control (Slot V)) (owned : owner f.pos = some (prev, body))
    (changed : f ≠ frame e f.pos prev body) :
    (codec e).read owner (some f) = none := by
  classical
  have pos : (codec e).position (some f) = some f.pos := rfl
  simp [Codec.read, pos, owned, emit, changed]

end RTDB.System.Multi.NativeControl
