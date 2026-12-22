import RTDB.Recovery.CheckpointReadback
import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

/-!
# The checkpoint store premises, assembled from the production readback

`RecoveredImage.Placement.root` installs a checkpoint from two store facts:
`Published` (the root register names the catalog) and `Opened` (a canonical read of the
reference). This module builds both from the decisions production takes, so recovery
from a newly installed checkpoint rests only on premises owned outside RTDB's own code.

* `Published.ofPublication`: the register winner is the answer of the verified
  `RootRegister::publication` (reclaim-ledger `collection/register.rs`, contract
  `out.is_some() == self.lookup(root).is_some()`; `lookup` is `listed`, see
  `RootRegister::membership`). Over positioned covered entries (`consistent()` in
  `collection/boundary.rs`) that answer is exactly the occupant of the position
  (`publication_occupant`), which is the register's `winner`.
* `assemble`: `Opened` from the unit-store read (`StoreRead`), the object's own
  authentication and masking admission (`Completion`), the codecs' acceptance (`Decoded`)
  and the native readback decision `CheckpointReadback.accepts` (linked to
  `readback::{names_publication, same_image, covered_head}` in the `checkpoint_readback`
  link area). The catalog digest check `Opened.checked` is the linked `same_image`
  decision; no field is supplied directly.
* `Completion` is what own-database recovery checks (`tx` replay, then
  `catalog::roots::open`): the object a committed `RootPublish` names, authenticated by
  its decoded basis and content digest (`matched`), and the masking admission
  `readback::admits_masking` that `durable_roots::ColdImage` decides for every owned root
  on the writer's encoding and on recovery's decoding (linked to
  `CheckpointReadback.admitsMasking`). `Opened.raised` and `Opened.sealedRaise` are
  derived from that decision (`Completion.raised`, `Completion.sealedRaise`). No Logkeeper
  root completion runs on this path and none is assumed.
* `placed`: a recovery `Placement` built from those decisions alone.

Premises that remain, by owner:
* unit store: `StoreRead` (the object and the pages `put_root` wrote are returned) and the
  content addressing behind `Completion.matched`;
* codecs: `Decoded` (the header and pages decode);
* unit store: `UnitStoreRegister` (the abstract `Store.register` names the winner of the
  register whose bytes `read_root_register` returned). The decoding is RTDB's own and verified:
  `RootRegister::stored` (`collection/validation.rs`) admits the bytes only as the writer's
  exact encoding of a consistent register (`StoredRegister`), so `Projected.positioned` is a
  contract and `Projected.winner` rests on the store alone (`Projected.ofStored`).
-/

namespace RTDB.System.Multi.NativeOpening

open _root_.Logkeeper.Ideal _root_.Logkeeper.Composition
open RecoveredImage
open RTDB.Recovery

variable {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}

/-! ## The register winner from the verified register read -/

/-- The covered entries of one production `RootRegister`, as (position, catalog) pairs in
storage order. -/
abbrev Covered (D : Type) := List (Nat × D)

/-- `RootRegister::publication(root).is_some()`: some covered entry names `root`. -/
def publication [DecidableEq D] (covered : Covered D) (root : Nat × D) : Bool :=
  decide (root ∈ covered)

/-- `positioned` in `collection/boundary.rs`: covered positions strictly ascend. -/
def Positioned (covered : Covered D) : Prop :=
  covered.Pairwise fun a b => a.1 < b.1

/-- The spec `RootRegister::occupant` (`collection/boundary.rs`): the catalog of the first
covered entry at position `n`. `RootRegister::publication_occupies` is the Verus statement of
`publication_occupant` below. -/
def occupant : Covered D → Nat → Option D
  | [], _ => none
  | (m, e) :: rest, n => if m = n then some e else occupant rest n

/-- Over positioned entries the publication answer is the occupant of its position. -/
theorem publication_occupant [DecidableEq D] {covered : Covered D} (pos : Positioned covered)
    (n : Nat) (d : D) :
    publication covered (n, d) = true ↔ occupant covered n = some d := by
  induction covered with
  | nil => simp [publication, occupant]
  | cons head rest ih =>
    obtain ⟨m, e⟩ := head
    obtain ⟨above, tail⟩ := List.pairwise_cons.mp pos
    by_cases same : m = n
    · subst same
      have absent : (m, d) ∉ rest := fun mem => Nat.lt_irrefl m (above _ mem)
      have shape : occupant ((m, e) :: rest) m = some e := by simp [occupant]
      rw [shape]
      unfold publication
      rw [decide_eq_true_eq, List.mem_cons]
      constructor
      · rintro (eq | mem)
        · rw [(Prod.mk.inj eq).2]
        · exact absurd mem absent
      · intro eq
        exact Or.inl (by rw [Option.some.inj eq])
    · have shape : occupant ((m, e) :: rest) n = occupant rest n := by simp [occupant, same]
      have other : (n, d) ≠ (m, e) := fun eq => same (Prod.mk.inj eq).1.symm
      rw [shape, ← ih tail]
      unfold publication
      rw [decide_eq_true_eq, decide_eq_true_eq, List.mem_cons]
      exact ⟨fun h => h.resolve_left other, Or.inr⟩

/-- Two catalogs cannot both be published at one position of a positioned register. -/
theorem publication_unique [DecidableEq D] {covered : Covered D} (pos : Positioned covered)
    {n : Nat} {d e : D} (left : publication covered (n, d) = true)
    (right : publication covered (n, e) = true) : d = e :=
  Option.some.inj (((publication_occupant pos n d).mp left).symm.trans
    ((publication_occupant pos n e).mp right))

/-- The store's register at `(db, n)` is the decoded production register. -/
structure Projected (store : Store A D) (db n : Nat) (covered : Covered D) : Prop where
  positioned : Positioned covered
  winner : (store.register db n).winner = occupant covered n

/-- What `CollectionRecords::read_root_register` decodes. The verified `RootRegister::stored`
(reclaim-ledger `collection/validation.rs`, Verus area `segment_collection`) takes stored bytes
only as `to_bytes`'s exact encoding of a register whose `consistent()` holds, and the first
clause of `consistent()` is `positioned`. `covered` projects its covered entries. -/
structure StoredRegister (D : Type) where
  covered : Covered D
  positioned : Positioned covered

/-- Unit store (trusted): the store's register for `db` at `n` names the winner of the register
whose bytes `read_root_register(db)` returned. -/
def UnitStoreRegister (store : Store A D) (db n : Nat) (read : StoredRegister D) : Prop :=
  (store.register db n).winner = occupant read.covered n

/-- `Projected` from the verified register read and the unit store alone. -/
theorem Projected.ofStored {store : Store A D} {db n : Nat} (read : StoredRegister D)
    (held : UnitStoreRegister store db n read) : Projected store db n read.covered :=
  ⟨read.positioned, held⟩

section General

variable {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {store : Store A D} {ref : RootRef Nat D} {i n : Nat} {s : Image A} {covered : Covered D}

/-- `Published` from a protected checkpoint and the verified register answer. -/
def Published.ofPublication [DecidableEq D] (pub : Protected line src store i n s ref)
    (proj : Projected store src.db n covered)
    (answer : publication covered (n, store.digest (writePages s)) = true) :
    RecoveredImage.Published line src store i n s ref :=
  { toProtected := pub
    won := proj.winner.trans ((publication_occupant proj.positioned _ _).mp answer) }

/-- Fault control: a refused register answer publishes nothing. -/
theorem Published.refused [DecidableEq D] (proj : Projected store src.db n covered)
    (refused : publication covered (n, store.digest (writePages s)) = false) :
    ¬ Nonempty (RecoveredImage.Published line src store i n s ref) := by
  rintro ⟨pub⟩
  have won : occupant covered n = some (store.digest (writePages s)) :=
    proj.winner.symm.trans pub.won
  rw [(publication_occupant proj.positioned _ _).mpr won] at refused
  cases refused

end General

/-! ## The canonical read from the native readback -/

/-- What the unit store returns for one reference: the object `put_root` wrote and the
catalog pages its header names. -/
structure StoreRead (store : Store A D) (ref : RootRef Nat D) where
  returned : Returned D
  found : store.lookup ref = some returned
  pages : Pages A
  available : store.pages returned.fetched.bytes.catalog = some pages

/-- Whether checkpoint evidence is a committed batch seal (`CheckpointEvidence::Committed`),
the flag `durable_roots::ColdImage` passes to `readback::admits_masking`. -/
def committedEvidence : _root_.Logkeeper.Ideal.Evidence D → Bool
  | .committed _ _ => true
  | .sealed _ => false

/-- What own-database recovery checks of the object a committed `RootPublish` names: the
object authenticates the reference by its decoded basis and content digest, and its own
masking position passes `readback::admits_masking` against the reference. -/
structure Completion (store : Store A D) (ref : RootRef Nat D) (r : Returned D) : Prop where
  matched : ref.Matches store.hash store.noRoot r.fetched
  masking : CheckpointReadback.admitsMasking r.fetched.bytes.mask ref.lastMasking ref.through
    (committedEvidence r.stored.evidence) = true

/-- The header's masking marker never passes the reference's: the admission decision. -/
theorem Completion.raised {store : Store A D} {ref : RootRef Nat D} {r : Returned D} (done : Completion store ref r) :
    r.fetched.bytes.mask ≤ ref.lastMasking := by
  have h := done.masking
  simp only [CheckpointReadback.admitsMasking, decide_eq_true_eq] at h
  exact h.1

/-- A raised marker stands only on sealed evidence: the admission refuses it on a committed
batch seal. -/
theorem Completion.sealedRaise {store : Store A D} {ref : RootRef Nat D} {r : Returned D} (done : Completion store ref r)
    (lt : r.fetched.bytes.mask < ref.lastMasking) : ∃ seg, r.stored.evidence = .sealed seg := by
  have h := done.masking
  simp only [CheckpointReadback.admitsMasking, decide_eq_true_eq] at h
  rcases h.2.2 with same | sealed
  · exfalso
    omega
  · cases e : r.stored.evidence with
    | committed S batch =>
      simp [e, committedEvidence] at sealed
    | sealed S => exact ⟨S, rfl⟩

/-- Fault control: a raised marker on a committed batch seal is refused. -/
theorem Completion.committed_raise_refused {store : Store A D} {ref : RootRef Nat D} {r : Returned D}
    {S : Nat} {batch} (committed : r.stored.evidence = .committed S batch)
    (lt : r.fetched.bytes.mask < ref.lastMasking) : ¬ Completion store ref r := by
  intro done
  obtain ⟨seg, sealed⟩ := done.sealedRaise lt
  rw [committed] at sealed
  cases sealed

/-- The header and page codecs accepted the bytes returned. -/
structure Decoded (store : Store A D) {ref : RootRef Nat D} (read : StoreRead store ref) : Prop where
  canonical : store.validHeader read.returned.fetched.bytes
  decoded : store.validPages read.pages

/-- The native readback runs over this read: its top digest is reconstructed from the
pages it visited, and the publication it checks names the header's catalog. -/
def Observes (store : Store A D) {ref : RootRef Nat D} (read : StoreRead store ref)
    (inst : CheckpointReadback.Installed D) (p : CheckpointReadback.Published D) : Prop :=
  inst.top = store.digest read.pages ∧ p.root = read.returned.fetched.bytes.catalog

variable {store : Store A D} {ref : RootRef Nat D}

/-- The catalog digest check is the native `same_image` decision. -/
theorem checked_of_accepts [DecidableEq D] {read : StoreRead store ref}
    {inst : CheckpointReadback.Installed D} {p : CheckpointReadback.Published D}
    (obs : Observes store read inst p) (accepted : CheckpointReadback.accepts inst p = true) :
    store.digest read.pages = read.returned.fetched.bytes.catalog := by
  obtain ⟨_, _, top, _⟩ := (CheckpointReadback.accepts_iff inst p).mp accepted
  rw [← obs.1, top, obs.2]

/-- Fault control: pages whose digest is not the header's catalog are refused by the native
readback, whatever else it observed. -/
theorem refuses_other_pages [DecidableEq D] {read : StoreRead store ref}
    {inst : CheckpointReadback.Installed D} {p : CheckpointReadback.Published D}
    (obs : Observes store read inst p)
    (other : store.digest read.pages ≠ read.returned.fetched.bytes.catalog) :
    CheckpointReadback.accepts inst p = false := by
  cases accepted : CheckpointReadback.accepts inst p with
  | false => rfl
  | true => exact absurd (checked_of_accepts obs accepted) other

/-- `Opened`, assembled from the store read, the root completion, the codecs and the native
readback decision. -/
def assemble [DecidableEq D] (read : StoreRead store ref) (done : Completion store ref read.returned)
    (valid : Decoded store read) (inst : CheckpointReadback.Installed D)
    (p : CheckpointReadback.Published D) (obs : Observes store read inst p)
    (accepted : CheckpointReadback.accepts inst p = true) : Opened store ref where
  fetched := read.returned.fetched
  stored := read.returned.stored
  loss := read.returned.loss
  found := read.found
  matched := done.matched
  raised := done.raised
  sealedRaise := done.sealedRaise
  pages := read.pages
  available := read.available
  checked := checked_of_accepts obs accepted
  canonical := valid.canonical
  decoded := valid.decoded

/-- The assembled read decodes exactly the pages the store returned. -/
theorem assemble_view [DecidableEq D] (read : StoreRead store ref)
    (done : Completion store ref read.returned) (valid : Decoded store read)
    (inst : CheckpointReadback.Installed D) (p : CheckpointReadback.Published D)
    (obs : Observes store read inst p) (accepted : CheckpointReadback.accepts inst p = true) :
    (assemble read done valid inst p obs accepted).view =
      decodePages read.pages read.returned.fetched.bytes.owed := rfl

/-- The store read an `Opened` read was made of. -/
def StoreRead.ofOpened (o : Opened store ref) : StoreRead store ref :=
  ⟨⟨o.fetched, o.stored, o.loss⟩, o.found, o.pages, o.available⟩

/-- Every `Opened` read passes the native readback over its own pages and catalog, for any
publication naming its cut, fold, frontier and time. So the native decision is exactly as
strong as `Opened.checked`: the assembly loses no canonical read. -/
theorem accepts_opened [DecidableEq D] (o : Opened store ref) (fold : D) (frontier : Nat)
    (tThrough : Int) (version : Nat) (covered : version ≤ frontier) :
    Observes store (StoreRead.ofOpened o)
        ⟨CheckpointReadback.topPage + ref.through, o.fetched.bytes.catalog, store.digest o.pages,
          fold, version, tThrough⟩
        ⟨ref.through, frontier, tThrough, o.fetched.bytes.catalog, fold⟩ ∧
      CheckpointReadback.accepts
        ⟨CheckpointReadback.topPage + ref.through, o.fetched.bytes.catalog, store.digest o.pages,
          fold, version, tThrough⟩
        ⟨ref.through, frontier, tThrough, o.fetched.bytes.catalog, fold⟩ = true := by
  refine ⟨⟨rfl, rfl⟩, ?_⟩
  rw [CheckpointReadback.accepts_iff]
  exact ⟨rfl, rfl, o.checked, rfl, covered, rfl⟩

section Recovery

variable {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {i n : Nat} {xs : List (Chunk V A)} {m : Material} {covered : Covered D}

/-- **Recovery from a newly installed checkpoint, from production decisions.** A run to the
cut, its fold, a protected checkpoint, the verified register answer and an accepted native
readback place the recovered image: its material is the fold and its receipts the projection
of the run's events. -/
theorem placed [DecidableEq D] (binding : Binding store) (prior : Run line src i n xs)
    (folded : materialize src xs = some m)
    (pub : Protected line src store i n ⟨m, Core.Resolve.Retained.project (events xs)⟩ ref)
    (proj : Projected store src.db n covered)
    (answer : publication covered (n, store.digest (writePages ⟨m, Core.Resolve.Retained.project (events xs)⟩)) = true)
    (read : StoreRead store ref) (done : Completion store ref read.returned) (valid : Decoded store read)
    (inst : CheckpointReadback.Installed D) (p : CheckpointReadback.Published D)
    (obs : Observes store read inst p) (accepted : CheckpointReadback.accepts inst p = true) :
    ∃ img, Placement line src store i n xs img ∧ img.material = m ∧
      img.receipts = Core.Resolve.Retained.project (events xs) := by
  have root := Placement.root prior folded (Published.ofPublication pub proj answer)
    (assemble read done valid inst p obs accepted)
  obtain ⟨_, mat, rows⟩ := root.sound binding
  exact ⟨_, root, Option.some.inj (mat.symm.trans folded), rows⟩

end Recovery

end RTDB.System.Multi.NativeOpening
