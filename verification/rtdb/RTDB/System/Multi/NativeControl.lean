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

/-! ## Reading a whole stream for one table

`recordCodec` reads the controls of one table.
Three rows of a customer stream are outside it.

* A row of another table. `effect` drops the table a control names (`scopeLost`), so the fold of one table would receive every table's publication.
  Production routes a publication by its table id to that table's own catalog (`fold-persisted/src/catalog_image/pages.rs`, `step`).
* A segment boundary or a writer claim. `Control` has no arm for them, so no owner evidence names them (`unowned`).
* A decision. Its opening belongs to the application's codec.

`Evidence.codec` adds these three and leaves the owned controls to `recordCodec`.
A row that no evidence names is refused, never read as a control without effect.
-/

/-- `effect` does not tell two tables apart, so nothing read from it can. -/
theorem scopeLost {t u : Nat} (p : Repr.Catalog.Publication) (different : t ≠ u) :
    effect (V := V) (.table (t, p)) = effect (V := V) (.table (u, p)) ∧
    ¬ ∃ table : Record.Control Command → Option Nat,
      table (effect (V := V) (.table (t, p))) = some t ∧
      table (effect (V := V) (.table (u, p))) = some u := by
  refine ⟨rfl, ?_⟩
  rintro ⟨table, left, right⟩
  exact different (Option.some.inj (left.symm.trans right))

/-- A row without owner evidence has no reading, whatever it carries. -/
theorem unowned (owner : Owners V) (basis : StreamBasis) (f : Core.Framed V)
    (absent : owner f.pos = none) :
    (recordCodec (A := A) e owner).read basis f = none := by
  have refused : (codec e).read owner (some f) = none := by
    have pos : (codec e).position (some f) = some f.pos := rfl
    simp [Codec.read, pos, absent]
  have decoded : ∀ v, (recordCodec (A := A) e owner).decode v f = none :=
    fun _ => congrArg (Option.map fun body : Control (Slot V) =>
      (Record.Body.control (effect body) : Record.Body A Command)) refused
  unfold Record.Codec.read
  cases basis.version f.pos with
  | none => rfl
  | some v =>
    show (recordCodec (A := A) e owner).interpret v f = none
    unfold Record.Codec.interpret
    cases f.stored.entry <;> simp only [decoded v]

/-- The effect of a control on the catalog of `table`. -/
def effectOn (table : Nat) : Control (Slot V) → Record.Control Command
  | .table (t, p) => if t = table then .material (.catalog (.publication p)) else .noop
  | .sectionAt _ | .cut _ => .noop

theorem effectOn_own (table : Nat) (p : Repr.Catalog.Publication) :
    effectOn (V := V) table (.table (table, p)) = effect (V := V) (.table (table, p)) :=
  ite_eq_left rfl

theorem effectOn_other {t table : Nat} (p : Repr.Catalog.Publication) (other : t ≠ table) :
    effectOn (V := V) table (.table (t, p)) = .noop :=
  ite_eq_right other

/-- A row that records a decision. -/
def isDecision (f : Core.Framed V) : Bool :=
  match f.stored.entry with
  | .batch b => b.key.isSome
  | _ => false

/-- A row that can only be a control: `Record.Codec.interpret` accepts no other
batch as one. -/
def isPlain (f : Core.Framed V) : Bool :=
  match f.stored.entry with
  | .batch b => b.key.isNone && b.ops.isEmpty && b.intake.isNone
  | _ => true

theorem plain_undecided {f : Core.Framed V} (plain : isPlain f = true) :
    ¬ isDecision f = true := by
  unfold isPlain at plain
  unfold isDecision
  cases entry : f.stored.entry with
  | batch b =>
    rw [entry] at plain
    have fields : (b.key.isNone && b.ops.isEmpty && b.intake.isNone) = true := plain
    show ¬ b.key.isSome = true
    cases key : b.key with
    | none => simp
    | some _ =>
      rw [key] at fields
      simp at fields
  | _ => exact Bool.false_ne_true

theorem frame_plain (n : Nat) (prev : Slot V) (body : Control (Slot V)) :
    isPlain (frame e n prev body) = true := by
  cases body with
  | table pair => cases pair; rfl
  | sectionAt _ => rfl
  | cut _ => rfl

/-- What a reader holds about the rows of one stream: the application's opening
of its decisions, the exact boundary and claim rows, and the owned controls. -/
structure Evidence (V A : Type) where
  decisions : Record.Codec V A Command
  seats : Nat → Option (Core.Framed V)
  owner : Owners V

/-- Keep the reading of an owned row unless the row publishes another table. -/
def scope (table : Nat) (owned : Option (Slot V × Control (Slot V)))
    (body : Record.Body A Command) : Record.Body A Command :=
  match owned with
  | some (_, .table (t, _)) => if t = table then body else .control .noop
  | _ => body

/-- The stream as the source of `table` reads it. -/
noncomputable def Evidence.codec (x : Evidence V A) (table : Nat) :
    Record.Codec V A Command where
  decode v f := by
    classical
    exact
      if isDecision f = true then x.decisions.decode v f
      else if x.seats f.pos = some f then some (.control .noop)
      else ((recordCodec e x.owner).decode v f).map (scope table (x.owner f.pos))

section Evidence

variable (x : Evidence V A) (table : Nat) {basis : StreamBasis}

private theorem controlled {f : Core.Framed V} {v : Nat} {c : Record.Control Command}
    (version : basis.version f.pos = some v) (plain : isPlain f = true)
    (decoded : (x.codec e table).decode v f = some (.control c)) :
    (x.codec e table).read basis f = some (.control v c) := by
  unfold Record.Codec.read
  rw [version, Option.bind_some]
  unfold Record.Codec.interpret
  rw [decoded]
  unfold isPlain at plain
  cases entry : f.stored.entry with
  | batch b =>
    rw [entry] at plain
    exact ite_eq_left plain
  | _ => rfl

/-- Decisions are read by the application's codec alone. -/
theorem readDecision {f : Core.Framed V} (decides : isDecision f = true) :
    (x.codec e table).read basis f = x.decisions.read basis f := by
  have same : ∀ v, (x.codec e table).decode v f = x.decisions.decode v f :=
    fun _ => ite_eq_left decides
  unfold Record.Codec.read Record.Codec.interpret
  simp only [same]

/-- A boundary or claim row has no effect on any table. -/
theorem readSeat {f : Core.Framed V} {v : Nat} (version : basis.version f.pos = some v)
    (plain : isPlain f = true) (held : x.seats f.pos = some f) :
    (x.codec e table).read basis f = some (.control v .noop) :=
  controlled e x table version plain
    ((ite_eq_right (plain_undecided plain)).trans (ite_eq_left held))

/-- An owned control is read through `recordCodec`, with its effect on this
table. -/
theorem readControl {n v : Nat} {prev : Slot V} {body : Control (Slot V)}
    (version : basis.version n = some v) (owned : x.owner n = some (prev, body))
    (free : x.seats n = none) :
    (x.codec e table).read basis (frame e n prev body) =
      some (.control v (effectOn table body)) := by
  have plain := frame_plain e n prev body
  have own : (recordCodec (A := A) e x.owner).decode v (frame e n prev body) =
      some (.control (effect body)) := by
    have h := (codec e).read_emit x.owner n prev body owned
    rw [emit] at h
    exact congrArg (Option.map fun b : Control (Slot V) =>
      (Record.Body.control (effect b) : Record.Body A Command)) h
  have seat : ¬ x.seats (frame e n prev body).pos = some (frame e n prev body) := by
    intro held
    have absent : x.seats (frame e n prev body).pos = none := free
    rw [absent] at held
    cases held
  have scopedDec : ((recordCodec (A := A) e x.owner).decode v (frame e n prev body)).map
      (scope table (x.owner (frame e n prev body).pos)) =
        some (.control (effectOn table body)) := by
    have here : x.owner (frame e n prev body).pos = some (prev, body) := owned
    rw [own, here]
    cases body with
    | table pair =>
      obtain ⟨t, p⟩ := pair
      by_cases mine : t = table <;> simp [scope, effectOn, effect, mine]
    | sectionAt _ => rfl
    | cut _ => rfl
  exact controlled e x table version plain
    ((ite_eq_right (plain_undecided plain)).trans ((ite_eq_right seat).trans scopedDec))

/-- Separating history. A row that decides nothing, is no known boundary or
claim, and is not the row its owner wrote there has no reading. A reader that
takes every empty batch for a control without effect accepts an altered cover. -/
theorem refused {f : Core.Framed V} (undecided : ¬ isDecision f = true)
    (seat : x.seats f.pos ≠ some f) (foreign : (codec e).read x.owner (some f) = none) :
    (x.codec e table).read basis f = none := by
  have own : ∀ v, (recordCodec (A := A) e x.owner).decode v f = none :=
    fun _ => congrArg (Option.map fun b : Control (Slot V) =>
      (Record.Body.control (effect b) : Record.Body A Command)) foreign
  have decoded : ∀ v, (x.codec e table).decode v f = none := by
    intro v
    refine (ite_eq_right undecided).trans ((ite_eq_right seat).trans ?_)
    rw [own v]
    rfl
  unfold Record.Codec.read
  cases basis.version f.pos with
  | none => rfl
  | some v =>
    show (x.codec e table).interpret v f = none
    unfold Record.Codec.interpret
    cases f.stored.entry <;> simp only [decoded v]

/-- An altered row at an owned place, by `malformed`. -/
theorem altered {f : Core.Framed V} {prev : Slot V} {body : Control (Slot V)}
    (undecided : ¬ isDecision f = true) (seat : x.seats f.pos ≠ some f)
    (owned : x.owner f.pos = some (prev, body)) (changed : f ≠ frame e f.pos prev body) :
    (x.codec e table).read basis f = none :=
  refused e x table undecided seat (malformed e x.owner f prev body owned changed)

end Evidence

end RTDB.System.Multi.NativeControl
