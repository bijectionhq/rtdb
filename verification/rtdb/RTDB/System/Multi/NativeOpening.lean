import RTDB.Recovery.CanonicalPages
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
* codecs: `Decoded` is the theorem `Decoded.ofCodecs` once the store's validity is acceptance by
  the canonical decoders (`Codecs.Reads`) and the read returned decoder outputs (`StoreRead.Bytes`).
  Both decoders end with the verified `canonical::is_encoding` (`CanonicalPages.checked`); the
  writer side (`Codecs.Reads.validHeader`, `validPages`) rests only on the library round trip
  `CanonicalPages.RoundTrips`;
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

/-- What the writer's encoding decides of an owned root before it writes it:
`durable_roots::ColdImage::of` (`check_reference`) refuses the root unless
`readback::admits_masking` holds of the root's own masking position `mask`, the checkpoint's
`named` and its cut `n`, on the checkpoint's evidence. The same decision recovery takes
(`Completion.masking`). -/
def ColdImageAdmits (cp : _root_.Logkeeper.Ideal.Checkpoint D B) (mask named n : Nat) : Prop :=
  CheckpointReadback.admitsMasking mask named n (committedEvidence cp.evidence) = true

/-- The root's own masking position never passes the checkpoint's. -/
theorem ColdImageAdmits.raised {cp : _root_.Logkeeper.Ideal.Checkpoint D B} {mask named n : Nat}
    (admits : ColdImageAdmits cp mask named n) : mask ≤ named := by
  unfold ColdImageAdmits at admits
  simp only [CheckpointReadback.admitsMasking, decide_eq_true_eq] at admits
  exact admits.1

/-- The checkpoint's masking position lies at or below its cut. -/
theorem ColdImageAdmits.bounded {cp : _root_.Logkeeper.Ideal.Checkpoint D B} {mask named n : Nat}
    (admits : ColdImageAdmits cp mask named n) : named ≤ n := by
  unfold ColdImageAdmits at admits
  simp only [CheckpointReadback.admitsMasking, decide_eq_true_eq] at admits
  exact admits.2.1

/-- A raised masking position stands only on sealed evidence (a park). -/
theorem ColdImageAdmits.park {cp : _root_.Logkeeper.Ideal.Checkpoint D B} {mask named n : Nat}
    (admits : ColdImageAdmits cp mask named n) (lt : mask < named) : ∃ seg, cp.evidence = .sealed seg := by
  unfold ColdImageAdmits at admits
  simp only [CheckpointReadback.admitsMasking, decide_eq_true_eq] at admits
  rcases admits.2.2 with same | sealed
  · exfalso
    omega
  · cases e : cp.evidence with
    | committed S batch => simp [e, committedEvidence] at sealed
    | sealed S => exact ⟨S, rfl⟩

/-- Fault control: the writer's decision refuses a raised masking position on a committed
batch seal, so `park` is not vacuous. -/
theorem ColdImageAdmits.committed_raise_refused {cp : _root_.Logkeeper.Ideal.Checkpoint D B}
    {mask named n S : Nat} {batch} (committed : cp.evidence = .committed S batch) (lt : mask < named) :
    ¬ ColdImageAdmits cp mask named n := by
  intro admits
  obtain ⟨seg, sealed⟩ := admits.park lt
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

/-! ## The codecs' acceptance from the canonical decoders -/

/-- The store's two codecs: the root object (`durable_roots::RootObject::{encode, decode}`, whose
root bytes `ColdImage::of` re-encodes), read as its `Header`, and the catalog page set
(`catalog/pages/codec.rs`). Both decoders end with the verified `canonical::is_encoding`, so each
is `CanonicalPages.checked` of its library decode. -/
structure Codecs (A D : Type) where
  header : CanonicalPages.Codec (Header D)
  pages : CanonicalPages.Codec (Pages A)

/-- The store's validity is acceptance by the canonical decoders: a header or page set is valid
exactly when some stored bytes decode to it. -/
structure Codecs.Reads (c : Codecs A D) (store : Store A D) : Prop where
  header : ∀ h, store.validHeader h ↔ ∃ b, CanonicalPages.checked c.header b = some h
  pages : ∀ p, store.validPages p ↔ ∃ b, CanonicalPages.checked c.pages b = some p

/-- The bytes a read returned, as the production decoders decoded them. -/
structure StoreRead.Bytes (c : Codecs A D) (read : StoreRead store ref) where
  header : List UInt8
  headerDecoded : CanonicalPages.checked c.header header = some read.returned.fetched.bytes
  pages : List UInt8
  pagesDecoded : CanonicalPages.checked c.pages pages = some read.pages

/-- **The codecs' acceptance is the decoders'.** A read whose header and pages the canonical
decoders returned is `Decoded`; nothing about the library decode is assumed. -/
theorem Decoded.ofCodecs {c : Codecs A D} {read : StoreRead store ref} (reads : c.Reads store)
    (bytes : read.Bytes c) : Decoded store read :=
  ⟨(reads.header _).mpr ⟨_, bytes.headerDecoded⟩, (reads.pages _).mpr ⟨_, bytes.pagesDecoded⟩⟩

/-- The stored root object is exactly the encoding of the header it decoded to. -/
theorem StoreRead.Bytes.header_encoded {c : Codecs A D} {read : StoreRead store ref}
    (bytes : read.Bytes c) : c.header.enc read.returned.fetched.bytes = bytes.header :=
  CanonicalPages.checked_some bytes.headerDecoded

/-- The stored pages are exactly the encoding of the page set they decoded to. -/
theorem StoreRead.Bytes.pages_encoded {c : Codecs A D} {read : StoreRead store ref}
    (bytes : read.Bytes c) : c.pages.enc read.pages = bytes.pages :=
  CanonicalPages.checked_some bytes.pagesDecoded

/-- Writer side: every header the encoder writes is valid, given the library round trip
(`RoundTrips`, the one trusted codec row). This discharges `Protected.canonical`. -/
theorem Codecs.Reads.validHeader {c : Codecs A D} (reads : c.Reads store)
    (rt : CanonicalPages.RoundTrips c.header) (h : Header D) : store.validHeader h :=
  (reads.header h).mpr ⟨_, CanonicalPages.checked_enc c.header rt h⟩

/-- Writer side: every page set the encoder writes is valid, given the library round trip. This
discharges `Protected.encoded`. -/
theorem Codecs.Reads.validPages {c : Codecs A D} (reads : c.Reads store)
    (rt : CanonicalPages.RoundTrips c.pages) (p : Pages A) : store.validPages p :=
  (reads.pages p).mpr ⟨_, CanonicalPages.checked_enc c.pages rt p⟩

/-- Two stored root objects that decode to one header are the same bytes: the header has one
stored form, so `Binding.header` is hash injectivity over encodings alone. -/
theorem StoreRead.Bytes.header_unique {c : Codecs A D} {read read' : StoreRead store ref}
    (bytes : read.Bytes c) (bytes' : read'.Bytes c)
    (same : read.returned.fetched.bytes = read'.returned.fetched.bytes) :
    bytes.header = bytes'.header := by
  rw [← bytes.header_encoded, ← bytes'.header_encoded, same]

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

/-- `Protected` with its masking fields from the writer's encoding: `raised`, `bounded` and
`park` are the `admits_masking` decision `durable_roots::ColdImage::of` takes on the root it
writes (`ColdImageAdmits`), not premises of their own. -/
def Protected.ofColdImage {store : Store A D} {s : Image A} {ref : RootRef Nat D}
    (cp : _root_.Logkeeper.Ideal.Checkpoint D B) (verified : cp.Verified H d0 (states i))
    (through : cp.through = n) (frontier : Nat) (mapped : src.basis.version n = some frontier)
    (mask : Nat) (admits : ColdImageAdmits cp mask ref.lastMasking n)
    (emitted : ref = certify store src.db cp s frontier mask ref.lastMasking)
    (canonical : store.validHeader (header store s cp.through frontier mask))
    (encoded : store.validPages (writePages s))
    (registered : (store.register src.db n).protects (store.digest (writePages s))) :
    Protected line src store i n s ref :=
  ⟨cp, verified, through, frontier, mapped, mask, admits.raised, admits.bounded, admits.park,
    emitted, canonical, encoded, registered⟩

/-- What `durable_roots::ColdImage::of` checks of the reference an owned root is published under
before it writes the root (`require_owner`, `check_reference`, `chain`): the checkpoint is of this
database (`cp.db.db == db`), its cut and masking position are the image's (`cp.through ==
self.through`, `cp.last_masking == self.last_masking`), the image's chain is the checkpoint's
(`basis_chain` of `RootBasis::Checkpoint`), and the checkpoint names the root bytes it carries
(`cp.names(&self.root)`), which are `ColdRoot::Root(own).encode()` with `own.through` the cut
(checked), `own.last_masking` the root's own masking position `mask`, and the catalog digest,
frontier and owed set of the image written. -/
structure ColdImageReference (store : Store A D) (src : Source B V A)
    (cp : _root_.Logkeeper.Ideal.Checkpoint D B) (s : Image A) (frontier mask : Nat)
    (ref : RootRef Nat D) : Prop where
  db : ref.db = src.db
  through : ref.through = cp.through
  chain : ref.chain = cp.chain
  names : ref.root = store.hash (header store s cp.through frontier mask)

/-- `Protected.emitted` is the writer's reference check: the reference a root is published under
is the certificate of the header it wrote. -/
theorem ColdImageReference.emitted {store : Store A D} {cp : _root_.Logkeeper.Ideal.Checkpoint D B}
    {s : Image A} {frontier mask : Nat} {ref : RootRef Nat D}
    (r : ColdImageReference store src cp s frontier mask ref) :
    ref = certify store src.db cp s frontier mask ref.lastMasking := by
  unfold certify
  rw [← r.names, ← r.through, ← r.chain, ← r.db]

/-- Fault control: a reference whose root digest is not the written header's is no
`ColdImageReference`, so `names` is not vacuous. -/
theorem ColdImageReference.other_root_refused {store : Store A D}
    {cp : _root_.Logkeeper.Ideal.Checkpoint D B} {s : Image A} {frontier mask : Nat}
    {ref : RootRef Nat D} (other : ref.root ≠ store.hash (header store s cp.through frontier mask)) :
    ¬ ColdImageReference store src cp s frontier mask ref :=
  fun r => other r.names

/-- `catalog::readback::reference_agrees` (link area `cold_image_reference`), the decision
`durable_roots::ColdImage::check_reference` takes on every owned root, on the writer's encoding
and on recovery's decoding: the checkpoint names the root bytes (`namesRoot`, `cp.names(&self.root)`),
the root's own cut, the image's cut and the checkpoint's cut are one position, and the
checkpoint's masking position is the image's. -/
def referenceAgrees (namesRoot : Bool) (ownThrough through cpThrough cpMasking masking : Nat) : Bool :=
  namesRoot && ownThrough == through && cpThrough == through && cpMasking == masking

/-- `ColdImageReference` from the production decision. `names` reads `cp.names(&self.root)`: the
checkpoint's root digest is the hash of the root bytes, which encode the header at the root's own
cut. `owner` is `require_owner` (`cp.db.db == db`), and `point`/`chain` say the reference is the
checkpoint's own cut and chain (`basis_chain` of `RootBasis::Checkpoint` is `cp.chain`). The
decision places the header at the checkpoint's cut. -/
theorem ColdImageReference.ofAgrees {store : Store A D}
    {cp : _root_.Logkeeper.Ideal.Checkpoint D B} {s : Image A}
    {frontier mask ownThrough through cpMasking masking : Nat} {ref : RootRef Nat D}
    {namesRoot : Bool}
    (agrees : referenceAgrees namesRoot ownThrough through cp.through cpMasking masking = true)
    (names : namesRoot = true → ref.root = store.hash (header store s ownThrough frontier mask))
    (owner : ref.db = src.db) (point : ref.through = cp.through) (chain : ref.chain = cp.chain) :
    ColdImageReference store src cp s frontier mask ref := by
  simp only [referenceAgrees, Bool.and_eq_true, beq_iff_eq] at agrees
  obtain ⟨⟨⟨named, own⟩, cut⟩, _⟩ := agrees
  refine ⟨owner, point, chain, ?_⟩
  rw [names named, own, cut]

/-- Fault control: a root whose own cut is not the image's is refused by the decision, so the
header the reference names cannot sit at another cut. -/
theorem referenceAgrees_other_cut {namesRoot : Bool} {ownThrough through cpThrough cpMasking masking : Nat}
    (other : ownThrough ≠ through) :
    referenceAgrees namesRoot ownThrough through cpThrough cpMasking masking = false := by
  simp [referenceAgrees, other]

/-- `Protected` with every field but the run's own checkpoint and its register protection taken
from the writer: masking from `ColdImageAdmits`, the reference from `ColdImageReference`, header
and page validity from the codecs (`Codecs.Reads`, resting on the trusted
`CanonicalPages.RoundTrips` row alone, on its encodable domain). `registered` is the register's
answer; on the publication path `RootPublication.published` derives it from the cycle's readback
(`Publication.observed`), so no field of the cycle supplies it directly. -/
def Protected.ofWriter {store : Store A D} {s : Image A} {ref : RootRef Nat D} {c : Codecs A D}
    (cp : _root_.Logkeeper.Ideal.Checkpoint D B) (verified : cp.Verified H d0 (states i))
    (through : cp.through = n) (frontier : Nat) (mapped : src.basis.version n = some frontier)
    (mask : Nat) (admits : ColdImageAdmits cp mask ref.lastMasking n)
    (written : ColdImageReference store src cp s frontier mask ref)
    (reads : c.Reads store) (headerTrip : CanonicalPages.RoundTrips c.header)
    (pagesTrip : CanonicalPages.RoundTrips c.pages)
    (registered : (store.register src.db n).protects (store.digest (writePages s))) :
    Protected line src store i n s ref :=
  Protected.ofColdImage cp verified through frontier mapped mask admits written.emitted
    (reads.validHeader headerTrip _) (reads.validPages pagesTrip _) registered

/-- `tx/src/replay/roots.rs` `on_stream` (link area `fold`, `link_publication_on_stream`): replay
takes a `RootPublish` met at `applied` only when its `through` lies before `applied` and the
replay stream's version of `through` is the publication's `frontier`. -/
def onStream (through applied frontier : Nat) (version : Option Nat) : Bool :=
  decide (through < applied) && version == some frontier

/-- `Protected.mapped` from replay: a root whose publication passed the stream check names the
stream's version of its cut as its frontier. -/
theorem mapped_of_onStream {basis : StreamBasis} {through applied frontier : Nat}
    (streamed : onStream through applied frontier (basis.version through) = true) :
    basis.version through = some frontier := by
  simp only [onStream, Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq] at streamed
  exact streamed.2

/-- `Protected.mapped` at an opening: replay aligns its stream at the opened root's cut and
frontier (`FrameCoordinates::aligned_at(through, frontier)`), so that root's frontier is mapped. -/
theorem mapped_of_aligned {basis : StreamBasis} {through frontier : Nat}
    (aligned : StreamBasis.alignedAt through frontier = some basis) :
    basis.version through = some frontier :=
  (StreamBasis.aligned_iff basis through frontier).mp aligned

/-- Fault control: a publication naming a frontier other than the stream's version of its cut
fails the stream check, so `mapped_of_onStream` is not vacuous. -/
theorem onStream_other_frontier {basis : StreamBasis} {through applied frontier : Nat}
    (other : basis.version through ≠ some frontier) :
    onStream through applied frontier (basis.version through) = false := by
  simp [onStream, other]

/-- `Protected.ofWriter` with `mapped` from replay's stream check on the root's publication
(`on_stream`), so every field but the run's checkpoint and the register protection comes from a
production decision. -/
def Protected.ofReplay {store : Store A D} {s : Image A} {ref : RootRef Nat D} {c : Codecs A D}
    (cp : _root_.Logkeeper.Ideal.Checkpoint D B) (verified : cp.Verified H d0 (states i))
    (through : cp.through = n) (frontier applied : Nat)
    (streamed : onStream n applied frontier (src.basis.version n) = true)
    (mask : Nat) (admits : ColdImageAdmits cp mask ref.lastMasking n)
    (written : ColdImageReference store src cp s frontier mask ref)
    (reads : c.Reads store) (headerTrip : CanonicalPages.RoundTrips c.header)
    (pagesTrip : CanonicalPages.RoundTrips c.pages)
    (registered : (store.register src.db n).protects (store.digest (writePages s))) :
    Protected line src store i n s ref :=
  Protected.ofWriter cp verified through frontier (mapped_of_onStream streamed) mask admits written
    reads headerTrip pagesTrip registered

end Recovery

end RTDB.System.Multi.NativeOpening
