import RTDB.System.Multi.ReplacementCustody
import RTDB.Log.Contract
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
is that the newest registered object reaches the cut. `basis::stands` is the
Verus statement for the production register. `Trim.root` adds that what answers
is a covered root that no edit ever released, and `basis::never_released` is its
Verus statement. An object that opens without
an entry is no licence: a collection may take it before the drop lands
(`unregisteredLoses`).

`Move.edit` is one write of `CollectionRecords::edit_roots`. Its three premises
follow the contract of `RootRegister::edited`, the only function that makes a
writable register.

* `kept` is `boundary::reaches`. `RootRegister::keeps_newest` decides it from
  the two newest entries (`newest`), and a refused edit is never sent.
* `tops`: a register with an entry has a newest one (`RootRegister::newest_cut`).
* `brought`: a newest entry was registered before, or its object is stored.
  `RootEdit::brings` says where a new entry comes from. A park's or a restore's
  comes through `CollectionRecords::park_checkpoint`, which takes the
  `ParkedObject` that `store_parked` returns once the object is written. A
  boundary's follows the store of its object. A wake's names a parked head
  whose object `register_woken_root` opened first. A logged one comes from a
  replayed `RootCovered`. That record names the position of its publication
  record, the replay accepts it only behind that very publication, and
  `append_root` appends a publication only for a stored object.
  `brought_object` is the Verus statement, over the publications so appended.
  That the append takes a stored object, and that a collection leaves the
  object until the edit lands, are read from the callers.

`edited` can refuse. A takeover needs a recovered history that carries the
logged entries (`winners::carried`), which is a fact of the replay. A park and
a restore need a seal at or beyond every covered root, which they ask for with
`RootRegister::admit_park` before the step they cannot take back. Without
either fact the edit is refused and no record is lost.

`brought` speaks of the newest entry only. An older entry can come back from
the replayed history when a floor rises to it, after its object was collected.
It then opens nothing, and the newest entry still answers.

`Trim.licence` starts from the empty shelf, so it proves that the newest entry
has a stored object (`shelved`) and does not assume it. Removing the register
of a disposed database is not a move here, because nothing recovers that
database.

Scope. The entries are one decoded observation of the register. `RootRegister`
also requires covered roots to ascend strictly by position, so it holds at most
one for each cut. These results do not use that. `TrimBasis::covers` also
requires the checkpoint to be of the log's database, which `Trim` leaves out
because this model has one database. The object must hold exactly the
checkpoint's cut (`trim_cut::held`), and here both are `ref.through`.
That a logged entry's catalog and the checkpoint come from one image is
supplied by `PublishedCheckpoint`. `Custody` supplies the readable object, its
selection and the acknowledged cover. No reader census is consulted here or in
the production sweep.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.RegisteredDrop

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RTDB.Log.RootStore (Object RootDisk RootRef lookup)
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

variable {W B X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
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

/-- `e` is registered and no entry lies past it. -/
def Newest (registered : Entry D → Prop) (e : Entry D) : Prop :=
  registered e ∧ ∀ x, registered x → x.cut ≤ e.cut

/-- One change. An edit of the register keeps the contract and brings no
newest entry before its object. An object is collected only while no entry
names it. -/
inductive Move (s : Shelf D) : Shelf D → Prop
  | upload (e : Entry D) : Move s ⟨s.registered, fun x => s.stored x ∨ x = e⟩
  | edit (next : Entry D → Prop) (kept : Kept s.registered next)
      (tops : ∀ e, next e → ∃ top, Newest next top)
      (brought : ∀ e, Newest next e → s.registered e ∨ s.stored e) :
      Move s ⟨next, s.stored⟩
  | collect (e : Entry D) (free : ¬ s.registered e) :
      Move s ⟨s.registered, fun x => s.stored x ∧ x ≠ e⟩

/-- A register with an entry has a newest one, and its object is stored. -/
def Shelved (s : Shelf D) : Prop :=
  (∀ e, s.registered e → ∃ top, Newest s.registered top) ∧
    ∀ e, Newest s.registered e → s.stored e

theorem shelvedStable : Stable Move (Shelved (D := D)) := by
  intro s t held move
  cases move with
  | upload _ => exact ⟨held.1, fun x top => Or.inl (held.2 x top)⟩
  | edit next kept tops brought =>
    refine ⟨tops, fun e top => ?_⟩
    rcases brought e top with old | stored
    · refine held.2 e ⟨old, fun x there => ?_⟩
      obtain ⟨further, after, beyond⟩ := kept x there
      exact Nat.le_trans beyond (top.2 further after)
    · exact stored
  | collect e free =>
    refine ⟨held.1, fun x top => And.intro (held.2 x top) (fun same => free ?_)⟩
    rw [← same]
    exact top.1

/-- A database before its first root. -/
def Shelf.empty : Shelf D := ⟨fun _ => False, fun _ => False⟩

theorem shelved {s : Shelf D} (run : Later Move Shelf.empty s) : Shelved s := by
  have start : Shelved (Shelf.empty : Shelf D) :=
    ⟨fun _ there => False.elim there, fun _ top => False.elim top.1⟩
  exact shelvedStable.later start run

/-- A replacement writer needs every record. A stored object at or beyond the
record's position answers for it. -/
def recovery : Duty (Shelf D) Nat :=
  ⟨fun _ _ => True, fun s p => ∃ e, s.stored e ∧ p ≤ e.cut⟩

/-- Some entry reaches `n`, and the newest entry has its object. -/
def Reaching (n : Nat) (s : Shelf D) : Prop :=
  (∃ e, s.registered e ∧ n ≤ e.cut) ∧ Shelved s

theorem reachingStable (n : Nat) : Stable Move (Reaching (D := D) n) := by
  intro s t held move
  refine ⟨?_, shelvedStable s t held.2 move⟩
  obtain ⟨x, named, reaches⟩ := held.1
  cases move with
  | upload _ => exact ⟨x, named, reaches⟩
  | edit next kept _ _ =>
    obtain ⟨further, after, beyond⟩ := kept x named
    exact ⟨further, after, Nat.le_trans reaches beyond⟩
  | collect _ _ => exact ⟨x, named, reaches⟩

theorem licensed {s : Shelf D} {n : Nat} (held : Reaching n s) :
    recovery.Licence Move (fun p => p ≤ n) s := by
  refine Duty.licence_of (reachingStable n) ?_ held
  intro u kept p within _
  obtain ⟨⟨e, named, reaches⟩, tops, stored⟩ := kept
  obtain ⟨top, last⟩ := tops e named
  exact ⟨top, stored top last,
    Nat.le_trans within (Nat.le_trans reaches (last.2 e named))⟩

/-- **The trim basis is a licence.** The decision read `book` from a register
that these moves made. Every record through the basis may then go, whenever
the drop lands, whichever writer sent it and however often. -/
theorem Trim.licence {book : List (Entry D)} {store : Store A D} {ref : RootRef Nat D}
    (trim : Trim book store ref) {s : Shelf D} (run : Later Move Shelf.empty s)
    (read : ∀ e, e ∈ book → s.registered e) :
    recovery.Licence Move (fun p => p ≤ ref.through) s := by
  cases trim.registered with
  | parked h =>
    obtain ⟨e, mem, cut, _⟩ := h
    exact licensed ⟨⟨e, read e mem, Nat.le_of_eq cut.symm⟩, shelved run⟩
  | logged _ h =>
    obtain ⟨e, mem, cut, _⟩ := h
    exact licensed ⟨⟨e, read e mem, Nat.le_of_eq cut.symm⟩, shelved run⟩

/-! ## The root that stays

`Trim.licence` ends with a stored object. A recovery also needs that object to
be a root still, one that the register covers and never let go. -/

/-- An entry stands at the cut `c`. -/
def At (registered : Entry D → Prop) (c : Nat) : Prop := ∃ e, registered e ∧ e.cut = c

/-- A shelf with its past: every cut that was ever covered, and every cut that
an edit once left without an entry. A released cut stays released here, even if
a replay brings its entry back. -/
structure Past (D : Type) where
  shelf : Shelf D
  covered : Nat → Prop
  released : Nat → Prop

def Past.empty : Past D := ⟨Shelf.empty, fun _ => False, fun _ => False⟩

inductive Passes (h : Past D) : Past D → Prop
  | mk (t : Shelf D) (move : Move h.shelf t) :
      Passes h ⟨t, fun c => h.covered c ∨ At t.registered c,
        fun c => h.released c ∨ (At h.shelf.registered c ∧ ¬ At t.registered c)⟩

/-- Every entry's cut is covered, and an entry lies past every released cut. -/
def Past.Upright (h : Past D) : Prop :=
  (∀ e, h.shelf.registered e → h.covered e.cut) ∧
    ∀ c, h.released c → ∃ e, h.shelf.registered e ∧ c < e.cut

/-- An edit that leaves a cut without an entry leaves one past it, and every
move keeps that. -/
theorem uprightStable : Stable Passes (Past.Upright (D := D)) := by
  intro h u held pass
  cases pass with
  | mk t move =>
    have kept : Kept h.shelf.registered t.registered := by
      cases move with
      | upload _ => exact fun e there => ⟨e, there, Nat.le_refl _⟩
      | edit _ kept _ _ => exact kept
      | collect _ _ => exact fun e there => ⟨e, there, Nat.le_refl _⟩
    refine ⟨fun e there => Or.inr ⟨e, there, rfl⟩, fun c gone => ?_⟩
    rcases gone with before | now
    · obtain ⟨e, there, past⟩ := held.2 c before
      obtain ⟨further, after, beyond⟩ := kept e there
      exact ⟨further, after, Nat.lt_of_lt_of_le past beyond⟩
    · obtain ⟨⟨e, there, cut⟩, absent⟩ := now
      obtain ⟨further, after, beyond⟩ := kept e there
      rw [cut] at beyond
      exact ⟨further, after,
        Nat.lt_of_le_of_ne beyond (fun same => absent ⟨further, after, same.symm⟩)⟩

/-- **A registered entry is answered by a live, covered root.** The newest entry
is covered, was never released, has its object and reaches as far. -/
theorem Past.root {h : Past D} (upright : h.Upright) (held : Shelved h.shelf) {e : Entry D}
    (named : h.shelf.registered e) :
    ∃ top, Newest h.shelf.registered top ∧ h.shelf.stored top ∧ h.covered top.cut ∧
      ¬ h.released top.cut ∧ e.cut ≤ top.cut := by
  obtain ⟨top, last⟩ := held.1 e named
  refine ⟨top, last, held.2 top last, upright.1 top last.1, fun gone => ?_, last.2 e named⟩
  obtain ⟨x, there, past⟩ := upright.2 top.cut gone
  exact Nat.not_lt_of_le (last.2 x there) past

/-- `Past.root` at every past that the moves make. -/
theorem Past.rooted {h : Past D} (run : Later Passes Past.empty h) :
    h.Upright ∧ Shelved h.shelf := by
  have start : (Past.empty : Past D).Upright ∧ Shelved (Past.empty : Past D).shelf :=
    ⟨⟨fun _ there => False.elim there, fun _ gone => False.elim gone⟩,
      ⟨fun _ there => False.elim there, fun _ top => False.elim top.1⟩⟩
  have stable : Stable Passes (fun x : Past D => x.Upright ∧ Shelved x.shelf) := by
    intro s t both pass
    refine ⟨uprightStable s t both.1 pass, ?_⟩
    cases pass with
    | mk u move => exact shelvedStable s.shelf u both.2 move
  exact stable.later start run

/-- **What a trim leaves to recover from.** However late the drop lands, a
covered root that was never released reaches the basis and has its object. -/
theorem Trim.root {book : List (Entry D)} {store : Store A D} {ref : RootRef Nat D}
    (trim : Trim book store ref) {s u : Past D} (made : Later Passes Past.empty s)
    (read : ∀ e, e ∈ book → s.shelf.registered e) (run : Later Passes s u) :
    ∃ top, Newest u.shelf.registered top ∧ u.shelf.stored top ∧ u.covered top.cut ∧
      ¬ u.released top.cut ∧ ref.through ≤ top.cut := by
  have stable : Stable Passes
      (fun x : Past D => x.Upright ∧ Reaching ref.through x.shelf) := by
    intro a b both pass
    refine ⟨uprightStable a b both.1 pass, ?_⟩
    cases pass with
    | mk t move => exact reachingStable ref.through a.shelf t both.2 move
  have start : s.Upright ∧ Reaching ref.through s.shelf := by
    have rooted := Past.rooted made
    refine ⟨rooted.1, ?_, rooted.2⟩
    cases trim.registered with
    | parked h =>
      obtain ⟨e, mem, cut, _⟩ := h
      exact ⟨e, read e mem, Nat.le_of_eq cut.symm⟩
    | logged _ h =>
      obtain ⟨e, mem, cut, _⟩ := h
      exact ⟨e, read e mem, Nat.le_of_eq cut.symm⟩
  obtain ⟨upright, ⟨e, named, reaches⟩, held⟩ := stable.later start run
  obtain ⟨top, last, there, covered, kept, high⟩ := Past.root upright held named
  exact ⟨top, last, there, covered, kept, Nat.le_trans reaches high⟩

/-- The entry a drop was decided on can leave the register before the drop
lands. The licence stands, because the newest entry is a further one. -/
theorem ownEntryEnds {s : Shelf D} {e further : Entry D} (held : Shelved s)
    (named : s.registered e) (top : Newest s.registered further) (other : further ≠ e) :
    ∃ t, Move s t ∧ ¬ t.registered e ∧ recovery.Licence Move (fun p => p ≤ e.cut) t := by
  have kept : Kept s.registered (fun x => s.registered x ∧ x ≠ e) :=
    fun x there => ⟨further, ⟨top.1, other⟩, top.2 x there⟩
  have move : Move s ⟨fun x => s.registered x ∧ x ≠ e, s.stored⟩ :=
    .edit _ kept
      (fun _ _ => ⟨further, ⟨top.1, other⟩, fun x left => top.2 x left.1⟩)
      (fun _ after => Or.inl after.1.1)
  have given : recovery.Licence Move (fun p => p ≤ e.cut) s :=
    licensed ⟨⟨e, named, Nat.le_refl _⟩, held⟩
  exact ⟨⟨fun x => s.registered x ∧ x ≠ e, s.stored⟩, move, fun still => still.2 rfl,
    given.later (Later.one move)⟩

/-- Keeping the cut is not enough. An entry registered before its object
passes the comparison of cuts and frees the object behind it. Once that object
is collected, nothing answers for the records. -/
theorem unstoredLoses (e further : Entry D) (beyond : e.cut ≤ further.cut)
    (other : further ≠ e) :
    Kept (fun x => x = e) (fun x => x = further) ∧
      ∃ u, Move (⟨fun x => x = further, fun x => x = e⟩ : Shelf D) u ∧
        recovery.asks u e.cut ∧ ¬ recovery.holds u e.cut := by
  refine ⟨fun x there => ⟨further, rfl, ?_⟩,
    ⟨fun x => x = further, fun x => x = e ∧ x ≠ e⟩,
    .collect e (fun same => other (Eq.symm same)), trivial, ?_⟩
  · have same : x = e := there
    rw [same]
    exact beyond
  · intro held
    obtain ⟨x, there, _⟩ := held
    exact there.2 there.1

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
