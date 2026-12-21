import RTDB.System.Multi.NativeControl

set_option autoImplicit false

namespace RTDB.System.Multi.ControlOpening

open NativeControl
open ProducedSuffix (Control)
open RecoveredImage (Command)

variable {V A : Type}

/-- Retained material interpretation after opening the root at eleven.
The already folded Own needs no pre-trim chain in the material reader. -/
inductive Section where
  | table (t : Nat) (p : Repr.Catalog.Publication)
  | root (s : NativePublication.Positioned.Section)
  | own (throughTx : Nat)
  /-- A claim's boundary cut, the first record of its segment: the sealed end it continues and the
  transaction it freezes (`FlushCut::Boundary { end, through_tx }`). -/
  | boundary (endLsn : Nat) (throughTx : Option Nat)
  deriving DecidableEq

def project : Control (Slot V) → Section
  | .table (t, p) => .table t p
  | .sectionAt s => .root s
  | .cut tip => .own tip.1

def Section.carrier (e : Encoding V) (n : Nat) : Section → Core.Entry V
  | .table t p => .publish (publication e t p)
  | .root _ | .own _ | .boundary _ _ => .batch ⟨e.time n, [], none, none⟩

def Section.material : Section → Record.Control Command
  | .table _ p => .material (.catalog (.publication p))
  | .root _ | .own _ | .boundary _ _ => .noop

/-- Authenticated opening of one physical Entry, before singleton selection.
The external decoder must reject invalid families, schemas and payloads.
A projected root does not establish equality of the full opened RootPublish. -/
structure Entry (V : Type) where
  db : Nat
  epoch : Nat
  record : Core.Framed V
  sections : List Section

structure Cold (V : Type) where
  db : Nat
  epoch : Nat
  openEntry : Core.Framed V → Option (Entry V)

noncomputable def select (db epoch : Nat) (e : Encoding V) (f : Core.Framed V)
    (x : Entry V) : Option Section := by
  classical
  exact match x.sections with
  | [s] =>
    if x.db = db ∧ x.epoch = epoch ∧ x.record = f ∧ f.stored.entry = s.carrier e f.pos
    then some s else none
  | _ => none

theorem selected (db epoch : Nat) (e : Encoding V) (f : Core.Framed V)
    (x : Entry V) (s : Section) :
    select db epoch e f x = some s ↔
      x.db = db ∧ x.epoch = epoch ∧ x.record = f ∧ x.sections = [s] ∧
        f.stored.entry = s.carrier e f.pos := by
  classical
  cases h : x.sections with
  | nil => simp [select, h]
  | cons a rest =>
    cases rest with
    | nil =>
      simp only [select, h]
      split
      · rename_i ok
        rcases ok with ⟨dbEq, epochEq, frameEq, carrierEq⟩
        constructor
        · intro eq
          cases eq
          exact ⟨dbEq, epochEq, frameEq, rfl, carrierEq⟩
        · rintro ⟨_, _, _, eq, _⟩
          cases eq
          rfl
      · rename_i bad
        constructor
        · intro eq
          cases eq
        rintro ⟨d, ep, fr, eq, body⟩
        cases eq
        exact False.elim (bad ⟨d, ep, fr, body⟩)
    | cons b tail => simp [select, h]

noncomputable def Cold.reader (c : Cold V) (e : Encoding V) : Record.Codec V A Command where
  decode _ f := ((c.openEntry f).bind (select c.db c.epoch e f)).map fun s =>
    .control s.material

def paired (db epoch : Nat) (f : Core.Framed V) (body : Control (Slot V)) : Entry V :=
  ⟨db, epoch, f, [project body]⟩

theorem read (c : Cold V) (e : Encoding V) (n v : Nat) (prev : Slot V)
    (body : Control (Slot V))
    (opened : c.openEntry (frame e n prev body) =
      some (paired c.db c.epoch (frame e n prev body) body))
    (version : HistoryA.basis.version n = some v) :
    (c.reader (A := A) e).read HistoryA.basis (frame e n prev body) =
      some (.control v (effect body)) := by
  have pick : select c.db c.epoch e (frame e n prev body)
      (paired c.db c.epoch (frame e n prev body) body) = some (project body) := by
    apply (selected ..).mpr
    refine ⟨rfl, rfl, rfl, rfl, ?_⟩
    cases body <;> rfl
  have pos : (frame e n prev body).pos = n := rfl
  have decoded : (c.reader (A := A) e).decode v (frame e n prev body) =
      some (.control (project body).material) := by
    simp [Cold.reader, opened, pick]
  rw [Record.Codec.read, pos, version]
  change (c.reader (A := A) e).interpret v (frame e n prev body) = _
  rw [Record.Codec.interpret, decoded]
  cases body <;> rfl

end RTDB.System.Multi.ControlOpening
