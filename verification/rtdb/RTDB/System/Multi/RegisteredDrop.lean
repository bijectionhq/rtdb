import RTDB.System.Multi.ReplacementCustody
import Logkeeper.Licence

/-!
See spec/reclamation.allium and dev/architecture/reclamation.md.

The production decision that lets a segment drop be sent, and its refinement
to the retirement of `ReplacementCustody`.

`CollectionRecords::trim_basis` makes the decision, for a fresh drop and for a
resumed one alike. The root register must select the replacement, and the
replacement's object must open as this database's root. `Trim` is the
`TrimBasis` it returns, the only value `drop_journalled_segment` takes.
`Trim.retires` is the refinement: when the basis covers the sealed end, the
premise `sr.E ≤ p.id.through` of `Custody.retire` follows and the segment
retires. The registration is recorded in `Trim` and is not used by `retires`;
`Custody` supplies the selection. The object the decision opened holds the
publication's contents. That is a fact of the store it read, not of the store
after the deletion.

Neither half of the decision gives the other. The register can name a
replacement whose object is gone (`unopened`). An object that opens can lack
its entry (`unregistered`).

The replacement can lie beyond the sealed end (`laterReplacement`), as when a
parked segment goes under the root registered since.
`RetirementA.LiveDropGate` asks for a checkpoint exactly at that end, so it
describes only the drops whose replacement is the end's own checkpoint.

A sealed entry names the whole object, a logged one only the catalog. The two
forms are not interchangeable: a logged entry admits every object of its
catalog (`loggedOnly`), so it never stands for a park's own seal.

The decision reads the register once and the drop lands later, perhaps after a
lost reply. `Shelf` is what can move in between: the register's entries and the
stored objects. `Trim.licence` says that the one reading suffices for every
later landing (`Logkeeper.Licence`). It does not say that the entry stays. A
later writer releases it behind a further one (`ownEntryEnds`), and what stays
is that some registered object reaches the cut. An object that opens without
an entry is no licence: a collection may take it before the drop lands
(`unregisteredLoses`).

`Move.edit` is one write of `CollectionRecords::edit_roots`, and `Kept` is the
contract it cites. In production `Kept` is `boundary::reaches`. The function
`RootRegister::keeps_newest` decides it from the two newest entries (`newest`),
and `edit_roots` refuses any other edit before it is sent. The postconditions
of `RootRegister::for_writer` and `RootRegister::park` give `Kept` when the
recovered history carries the logged entries (`winners::carried`) and when no
entry lies past the park. The async callers supply those two facts, and no
Verus proof reaches them. That every entry an edit leaves has a stored object
stays a premise of `Move.edit`. Removing the register of a disposed database is
not a move here, because nothing recovers that database.

Scope. The entries are one decoded observation of the register. `RootRegister`
also requires covered roots to ascend strictly by position, so it holds at most
one for each cut. These results do not use that. `TrimBasis::covers` also
requires the checkpoint to be of the log's database, which `Trim` leaves out
because this model has one database. It lets nothing go above the lower of the
opened root's own cut and the checkpoint's, and here both are `ref.through`.
That a logged entry's catalog and the checkpoint come from one image is
supplied by `PublishedCheckpoint`. `Custody` supplies the readable object, its
selection and the acknowledged cover. No reader census is consulted here or in
the production sweep.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.RegisteredDrop

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open _root_.Logkeeper.Composition.Published
open RecoveredImage RootPublication ReplacementCustody
open _root_.Logkeeper.Licence (Later Stable Duty World)

noncomputable section

variable {D : Type}

/-! ## The decision -/

/-- A covered entry. `object` is the digest of the whole sealed image, and
`none` for the entry of a logged publication. -/
structure Entry (D : Type) where
  cut : Nat
  catalog : D
  object : Option D

/-- The fields of a checkpoint the decision reads. -/
structure Named (D : Type) where
  through : Nat
  root : D

def Entry.admits (e : Entry D) (root : D) : Prop :=
  ∀ held, e.object = some held → held = root

/-- `RootRegister::selects_seal`. -/
def Sealed (book : List (Entry D)) (c : Named D) : Prop :=
  ∃ e, e ∈ book ∧ e.cut = c.through ∧ e.object = some c.root

/-- `RootRegister::published_image`. -/
def Logged (book : List (Entry D)) (catalog : D) (c : Named D) : Prop :=
  ∃ e, e ∈ book ∧ e.cut = c.through ∧ e.catalog = catalog ∧ e.admits c.root

inductive Registered (book : List (Entry D)) (c : Named D) : Prop
  | parked (h : Sealed book c)
  | logged (catalog : D) (h : Logged book catalog c)

/-! ## The refinement -/

variable {W B X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {store : Store A D} {i : Nat} {p : Plan} {image : Image A}
  {ref : RootRef Nat D}

/-- What the decision reads of a publication's reference. -/
def named (ref : RootRef Nat D) : Named D := ⟨ref.through, ref.root⟩

variable [DecidableEq D] {disk : RootDisk Nat D (Header D)}
  {obj : Object Nat D (Header D)} {m k : Nat}

/-- `TrimBasis`: a registered replacement that opens. -/
structure Trim (book : List (Entry D)) (store : Store A D) (ref : RootRef Nat D) : Prop where
  registered : Registered book (named ref)
  opens : Nonempty (Opened store ref)

/-- A drop below the basis retires the segment, and the object the decision
opened holds the publication's contents. -/
theorem Trim.retires (inj : ChainInjective H) (binding : Binding store)
    {book : List (Entry D)} {x : Publication line src store i p image ref}
    {s : Sys Nat W B X} {T P q floor a b : Nat} {sr : SealRec Nat} {mid last : Sys Nat W B X}
    (trim : Trim book store ref) (covers : sr.E ≤ ref.through)
    (held : Custody x disk obj m k)
    (again : _root_.Logkeeper.HistoryReclamation.Again H d0 s T P q floor sr a b mid last)
    (ends : s.sealed P = some sr) (later : Steps H d0 last (states k))
    (distinct : x.segment ≠ P) :
    Survival x disk obj k P sr ∧
      ∃ read : Opened store ref, read.view = (image.material, directory image.receipts) := by
  obtain ⟨read⟩ := trim.opens
  have reach : sr.E ≤ p.id.through := by
    rw [← through_eq x]
    exact covers
  exact ⟨held.retire inj again ends later distinct reach, read, served x binding read⟩

omit [DecidableEq D] in
/-- A publication whose object opens has a basis from the entry its cover row
leaves, so the refinement is not empty. -/
theorem ofPublication (x : Publication line src store i p image ref)
    (read : Opened store ref) :
    Trim [⟨p.id.through, store.digest (writePages image), none⟩] store ref := by
  refine ⟨.logged (store.digest (writePages image))
    ⟨⟨p.id.through, store.digest (writePages image), none⟩, List.mem_singleton.mpr rfl,
      (through_eq x).symm, rfl, ?_⟩, ⟨read⟩⟩
  intro held impossible
  simp at impossible

omit [DecidableEq D] in
/-- An entry that agrees with the register's winner at the publication's cut
names the publication's own catalog. -/
theorem ownCatalog (x : Publication line src store i p image ref) {e : Entry D}
    (agrees : (store.register src.db e.cut).winner = some e.catalog)
    (cut : e.cut = p.id.through) : e.catalog = store.digest (writePages image) := by
  have won := (RootPublication.published x).won
  rw [← cut, agrees] at won
  exact Option.some.inj won

omit [DecidableEq D] in
/-- A sealed entry admits one header. -/
theorem sealedHeader (binding : Binding store) {e : Entry D} {u v : Header D}
    (validU : store.validHeader u) (validV : store.validHeader v)
    (held : e.object = some (store.hash v)) (admitted : e.admits (store.hash u)) : u = v :=
  binding.header validU validV (admitted _ held).symm

/-! ## Separators -/

omit [DecidableEq D] in
/-- The register names a replacement whose object is gone. -/
theorem unopened (store : Store A D) (ref : RootRef Nat D) (catalog : D) :
    let book : List (Entry D) := [⟨ref.through, catalog, none⟩]
    Registered book (named ref) ∧
      ¬ Trim book { store with lookup := fun _ => none } ref := by
  refine ⟨.logged catalog
    ⟨⟨ref.through, catalog, none⟩, List.mem_singleton.mpr rfl, rfl, rfl, ?_⟩, ?_⟩
  · intro held impossible
    simp at impossible
  · intro trim
    obtain ⟨read⟩ := trim.opens
    have absent := read.found
    cases absent

omit [DecidableEq D] in
/-- The object opens and the register has no entry for it. -/
theorem unregistered (read : Opened store ref) :
    Nonempty (Opened store ref) ∧ ¬ Trim ([] : List (Entry D)) store ref := by
  refine ⟨⟨read⟩, ?_⟩
  intro trim
  cases trim.registered with
  | parked h =>
    obtain ⟨e, mem, _⟩ := h
    cases mem
  | logged _ h =>
    obtain ⟨e, mem, _⟩ := h
    cases mem

theorem loggedAt (cut catalog root : Nat) :
    Logged [(⟨cut, catalog, none⟩ : Entry Nat)] catalog ⟨cut, root⟩ := by
  refine ⟨⟨cut, catalog, none⟩, List.mem_singleton.mpr rfl, rfl, rfl, ?_⟩
  intro held impossible
  simp at impossible

/-- A logged entry covers its publication and any other object of the same
catalog, and stands for no park's seal. -/
theorem loggedOnly :
    let book : List (Entry Nat) := [⟨7, 1, none⟩]
    (∀ root, Logged book 1 ⟨7, root⟩) ∧ ∀ root, ¬ Sealed book ⟨7, root⟩ := by
  refine ⟨fun root => loggedAt 7 1 root, ?_⟩
  intro root covered
  obtain ⟨e, mem, _, object⟩ := covered
  rw [List.mem_singleton.mp mem] at object
  simp at object

/-- The registered replacement reaches eleven and the parked segment ends at
seven, where no entry stands. -/
theorem laterReplacement :
    let book : List (Entry Nat) := [⟨11, 1, none⟩]
    Registered book ⟨11, 5⟩ ∧ 7 ≤ (⟨11, 5⟩ : Named Nat).through ∧
      ¬ Registered book ⟨7, 3⟩ := by
  refine ⟨.logged 1 (loggedAt 11 1 5), by decide, ?_⟩
  intro registered
  cases registered with
  | parked h =>
    obtain ⟨e, mem, cut, _⟩ := h
    rw [List.mem_singleton.mp mem] at cut
    simp at cut
  | logged _ h =>
    obtain ⟨e, mem, cut, _⟩ := h
    rw [List.mem_singleton.mp mem] at cut
    simp at cut

/-- A later writer moves the register past the parked cut, and the park's own
seal is then unregistered. A settled row answers its retry, and an unsettled
drop needs a root registered since. -/
theorem movedOn :
    Sealed [(⟨7, 1, some 5⟩ : Entry Nat)] ⟨7, 5⟩ ∧
      ¬ Registered [(⟨8, 2, some 6⟩ : Entry Nat)] ⟨7, 5⟩ := by
  refine ⟨⟨⟨7, 1, some 5⟩, List.mem_singleton.mpr rfl, rfl, rfl⟩, ?_⟩
  intro registered
  cases registered with
  | parked h =>
    obtain ⟨e, mem, cut, _⟩ := h
    rw [List.mem_singleton.mp mem] at cut
    simp at cut
  | logged _ h =>
    obtain ⟨e, mem, cut, _⟩ := h
    rw [List.mem_singleton.mp mem] at cut
    simp at cut

end

/-! ## Between the decision and the drop -/

section Landing

variable {A D : Type}

/-- The register's covered entries and the objects that are stored. -/
structure Shelf (D : Type) where
  registered : Entry D → Prop
  stored : Entry D → Prop

/-- The contract of a register edit, `boundary::reaches`: every entry has one
at or beyond its cut afterwards. -/
def Kept (old next : Entry D → Prop) : Prop :=
  ∀ e, old e → ∃ further, next further ∧ e.cut ≤ further.cut

/-- `RootRegister::keeps_newest`: comparing the newest entries decides the
contract. -/
theorem newest {old next : Entry D → Prop} {held kept : Entry D} (named : old held)
    (top : ∀ e, old e → e.cut ≤ held.cut) (last : next kept)
    (high : ∀ e, next e → e.cut ≤ kept.cut) : Kept old next ↔ held.cut ≤ kept.cut := by
  constructor
  · intro contract
    obtain ⟨further, there, beyond⟩ := contract held named
    exact Nat.le_trans beyond (high further there)
  · intro beyond e there
    exact ⟨kept, last, Nat.le_trans (top e there) beyond⟩

/-- One change. An edit of the register keeps the contract, and an object is
collected only once no entry names it. -/
inductive Move (s : Shelf D) : Shelf D → Prop
  | upload (e : Entry D) : Move s ⟨s.registered, fun x => s.stored x ∨ x = e⟩
  | edit (next : Entry D → Prop) (kept : Kept s.registered next)
      (there : ∀ e, next e → s.stored e) : Move s ⟨next, s.stored⟩
  | collect (e : Entry D) (free : ¬ s.registered e) :
      Move s ⟨s.registered, fun x => s.stored x ∧ x ≠ e⟩

/-- A replacement writer needs every record. A stored object at or beyond the
record's position answers for it. -/
def recovery : Duty (Shelf D) Nat :=
  ⟨fun _ _ => True, fun s p => ∃ e, s.stored e ∧ p ≤ e.cut⟩

/-- Some registered object reaches `n`. -/
def Reaching (n : Nat) (s : Shelf D) : Prop :=
  ∃ e, s.registered e ∧ s.stored e ∧ n ≤ e.cut

theorem reachingStable (n : Nat) : Stable Move (Reaching (D := D) n) := by
  intro s t held move
  obtain ⟨x, named, there, reaches⟩ := held
  cases move with
  | upload _ => exact ⟨x, named, Or.inl there, reaches⟩
  | edit next kept stored =>
    obtain ⟨further, after, beyond⟩ := kept x named
    exact ⟨further, after, stored further after, Nat.le_trans reaches beyond⟩
  | collect e free =>
    refine ⟨x, named, ⟨there, fun same => free ?_⟩, reaches⟩
    rw [← same]
    exact named

theorem licensed {s : Shelf D} {n : Nat} (held : Reaching n s) :
    recovery.Licence Move (fun p => p ≤ n) s := by
  refine Duty.licence_of (reachingStable n) ?_ held
  intro u kept p within _
  obtain ⟨e, _, there, reaches⟩ := kept
  exact ⟨e, there, Nat.le_trans within reaches⟩

/-- **The trim basis is a licence.** The decision read `book` from the register
and opened its object. Every record through the basis may then go, whenever
the drop lands and however often it is sent. -/
theorem Trim.licence {book : List (Entry D)} {store : Store A D} {ref : RootRef Nat D}
    (trim : Trim book store ref) {s : Shelf D} (read : ∀ e, e ∈ book → s.registered e)
    (opened : Opened store ref → ∀ e, e ∈ book → e.cut = ref.through → s.stored e) :
    recovery.Licence Move (fun p => p ≤ ref.through) s := by
  obtain ⟨object⟩ := trim.opens
  cases trim.registered with
  | parked h =>
    obtain ⟨e, mem, cut, _⟩ := h
    exact licensed ⟨e, read e mem, opened object e mem cut, Nat.le_of_eq cut.symm⟩
  | logged _ h =>
    obtain ⟨e, mem, cut, _⟩ := h
    exact licensed ⟨e, read e mem, opened object e mem cut, Nat.le_of_eq cut.symm⟩

/-- The entry a drop was decided on can leave the register before the drop
lands. The licence stands, because a further entry took its place. -/
theorem ownEntryEnds {s : Shelf D} {e further : Entry D} (named : s.registered e)
    (stored : ∀ x, s.registered x → s.stored x) (next : s.registered further)
    (other : further ≠ e) (beyond : e.cut ≤ further.cut) :
    ∃ t, Move s t ∧ ¬ t.registered e ∧ recovery.Licence Move (fun p => p ≤ e.cut) t := by
  have kept : Kept s.registered (fun x => s.registered x ∧ x ≠ e) := by
    intro x there
    rcases Classical.em (x = e) with same | differs
    · refine ⟨further, ⟨next, other⟩, ?_⟩
      rw [same]
      exact beyond
    · exact ⟨x, ⟨there, differs⟩, Nat.le_refl _⟩
  have move : Move s ⟨fun x => s.registered x ∧ x ≠ e, s.stored⟩ :=
    .edit _ kept (fun x left => stored x left.1)
  have given : recovery.Licence Move (fun p => p ≤ e.cut) s :=
    licensed ⟨e, named, stored e named, Nat.le_refl _⟩
  exact ⟨⟨fun x => s.registered x ∧ x ≠ e, s.stored⟩, move, fun still => still.2 rfl, given.later (Later.one move)⟩

/-- The object opens and no entry names it. The drop is harmless in the state
that was read. The object is collected before the drop lands, and the records
through its cut are gone with nothing to answer for them. -/
theorem unregisteredLoses (e : Entry D) :
    let s : Shelf D := ⟨fun _ => False, fun x => x = e⟩
    recovery.Met (fun p => p ≤ e.cut) s ∧
      ∃ w : World (Shelf D) Nat,
        Later (_root_.Logkeeper.Licence.Step Move (fun p => p ≤ e.cut)) (World.intact s) w ∧
          w.gone e.cut ∧ recovery.asks w.state e.cut ∧ ¬ recovery.holds w.state e.cut := by
  intro s
  have move : Move s ⟨s.registered, fun x => s.stored x ∧ x ≠ e⟩ := .collect e (fun named => named)
  refine ⟨fun p within _ => ⟨e, rfl, within⟩,
    Duty.loses (Later.one move) (Nat.le_refl _) trivial ?_⟩
  intro held
  obtain ⟨x, there, _⟩ := held
  exact there.2 there.1

end Landing

end RTDB.System.Multi.RegisteredDrop
