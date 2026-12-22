import RTDB.System.Multi.CheckpointMaterial
import RTDB.System.Multi.SuccessorFlush

set_option autoImplicit false

/-!
The second physical image of the customer cycle. After A, B, C and D the
successor flush writes three table files, material, session and receipt,
into reserved names on create-only media and publishes one catalog root
over them. The receipt table is the packed compact projection of the
journal events through D. Opening reads only the root-authenticated tree
and the named objects, and rejects a torn, swapped, missing or occupied
file before any table content is exposed.

The generic laws below hold for any contents. `Customer` specializes them
to one reached root: its database, cut and digest, the exact three table
contents, the fresh object names, the persisted first and last versions,
four keyed receipts packed from the journal and the serving boot.
`Disk` separates the staged view of the writing node from the durable
media that a cold restart sees. Writes are create-only against the staged
view, the barrier makes them durable, and a crash keeps only the durable
media. `checkedRead` is the only reader a consumer holds: it refuses a
claim from another boot and then authenticates root pages and file bytes
on the durable media.
-/

namespace RTDB.System.Multi.SecondImage

open RTDB.Repr.Catalog (File)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial (Tree Encoding Payload pack lookup_pack)

variable {M S R : Type}

/-- Typed content of the three tables in catalog order. -/
structure Contents (M S R : Type) where
  material : M
  session : S
  receipt : R

structure TableCodecs (M S R : Type) where
  material : Codec M
  session : Codec S
  receipt : Codec R

/-- Data object names drawn by the three producer attempts of one flush.
The Rust caller reserves each before polling an upload and refuses a
repeated producer namespace inside the cut. -/
structure Names where
  material : Nat
  session : Nat
  receipt : Nat

structure Files where
  material : File
  session : File
  receipt : File

def Files.swap (fs : Files) : Files := ⟨fs.session, fs.material, fs.receipt⟩

/-- One sealed output. Its digest binds the exact bytes the producer wrote. -/
def fileOf (hash : Bytes → Nat) (name first last : Nat) (bytes : Bytes) : File :=
  ⟨name, hash bytes, name, first, last, true⟩

def outputs (c : TableCodecs M S R) (n : Names) (x : Contents M S R) : List (Nat × Bytes) :=
  [(n.material, c.material.encode x.material), (n.session, c.session.encode x.session),
    (n.receipt, c.receipt.encode x.receipt)]

def files (hash : Bytes → Nat) (c : TableCodecs M S R) (n : Names) (first last : Nat)
    (x : Contents M S R) : Files :=
  ⟨fileOf hash n.material first last (c.material.encode x.material),
    fileOf hash n.session first last (c.session.encode x.session),
    fileOf hash n.receipt first last (c.receipt.encode x.receipt)⟩

/-- Table pages live in the catalog name space, separate from file names. -/
def slot (through table : Nat) (f : File) :
    RTDB.Repr.Catalog.Pages.Entry (Nat × Nat) Nat (RTDB.Repr.Catalog.Pages.Table Nat Nat File) :=
  ⟨(table, f.last), 8 * through + 2 * table, [⟨0, 8 * through + 2 * table + 1, f⟩]⟩

def tree (db through : Nat) (fs : Files) : Tree :=
  ⟨(db, through), [slot through 1 fs.material, slot through 2 fs.session, slot through 3 fs.receipt]⟩

/-- Select the three single-file tables by their table identities. -/
def select (t : Tree) : Option (File × File × File) :=
  match t.tables with
  | [⟨k₁, _, [⟨_, _, a⟩]⟩, ⟨k₂, _, [⟨_, _, b⟩]⟩, ⟨k₃, _, [⟨_, _, r⟩]⟩] =>
    if k₁.1 = 1 ∧ k₂.1 = 2 ∧ k₃.1 = 3 then some (a, b, r) else none
  | _ => none

theorem select_tree (db through : Nat) (fs : Files) :
    select (tree db through fs) = some (fs.material, fs.session, fs.receipt) := rfl

/-! Create-only media. A held name is adopted only for identical bytes. -/

abbrev Media := Nat → Option Bytes

def place (m : Media) (k : Nat) (b : Bytes) : Media := fun j => if j = k then some b else m j

def put (m : Media) (k : Nat) (b : Bytes) : Option Media :=
  match m k with
  | none => some (place m k b)
  | some old => if old = b then some m else none

def write (m : Media) : List (Nat × Bytes) → Option Media
  | [] => some m
  | (k, b) :: rest => (put m k b).bind fun next => write next rest

def installed (m : Media) (c : TableCodecs M S R) (n : Names) (x : Contents M S R) : Media :=
  place (place (place m n.material (c.material.encode x.material)) n.session
    (c.session.encode x.session)) n.receipt (c.receipt.encode x.receipt)

theorem place_same (m : Media) (k : Nat) (b : Bytes) : place m k b k = some b := by
  simp [place]

theorem place_other {m : Media} {k j : Nat} {b : Bytes} (ne : j ≠ k) : place m k b j = m j := by
  simp [place, ne]

theorem put_free {m : Media} {k : Nat} (b : Bytes) (free : m k = none) :
    put m k b = some (place m k b) := by
  simp [put, free]

/-- Read the bytes at the file name and authenticate them by the recorded digest. -/
def openFile {X : Type} (hash : Bytes → Nat) (codec : Codec X) (m : Media) (f : File) : Option X :=
  (m f.name).bind fun bytes => if hash bytes = f.digest then codec.decode bytes else none

theorem openFile_stored {X : Type} (hash : Bytes → Nat) (codec : Codec X) {m : Media}
    (name first last : Nat) (v : X) (held : m name = some (codec.encode v)) :
    openFile hash codec m (fileOf hash name first last (codec.encode v)) = some v := by
  simp [openFile, fileOf, held, codec.decode_encode]

/-- The only reader of the second image: root pages, then the three files. -/
def openImage (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (root : Nat)
    (pages : CheckpointPages Nat) (m : Media) : Option (Contents M S R) :=
  (restore hash enc root pages).bind fun t =>
    (select t).bind fun (a, b, r) =>
      (openFile hash c.material m a).bind fun x =>
        (openFile hash c.session m b).bind fun y =>
          (openFile hash c.receipt m r).bind fun z => some ⟨x, y, z⟩

/-- Positive construction. Distinct reserved names that are still free on
the media are created exactly once, and the published root opens to the
very contents the producers wrote. -/
theorem written (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (n : Names)
    (d₁ : n.material ≠ n.session) (d₂ : n.material ≠ n.receipt) (d₃ : n.session ≠ n.receipt)
    (m : Media) (f₁ : m n.material = none) (f₂ : m n.session = none) (f₃ : m n.receipt = none)
    (db through first last : Nat) (x : Contents M S R) :
    write m (outputs c n x) = some (installed m c n x) ∧
    openImage hash enc c (rootDigest hash enc (tree db through (files hash c n first last x)))
      (checkpointPages hash enc (tree db through (files hash c n first last x)))
      (installed m c n x) = some x := by
  have s₂ : place m n.material (c.material.encode x.material) n.session = none := by
    rw [place_other (Ne.symm d₁)]
    exact f₂
  have s₃ : place (place m n.material (c.material.encode x.material)) n.session
      (c.session.encode x.session) n.receipt = none := by
    rw [place_other (Ne.symm d₃), place_other (Ne.symm d₂)]
    exact f₃
  have h₁ : installed m c n x n.material = some (c.material.encode x.material) := by
    unfold installed
    rw [place_other d₂, place_other d₁, place_same]
  have h₂ : installed m c n x n.session = some (c.session.encode x.session) := by
    unfold installed
    rw [place_other d₃, place_same]
  have h₃ : installed m c n x n.receipt = some (c.receipt.encode x.receipt) := by
    unfold installed
    rw [place_same]
  have o₁ : openFile hash c.material (installed m c n x) (files hash c n first last x).material =
      some x.material := openFile_stored hash c.material n.material first last x.material h₁
  have o₂ : openFile hash c.session (installed m c n x) (files hash c n first last x).session =
      some x.session := openFile_stored hash c.session n.session first last x.session h₂
  have o₃ : openFile hash c.receipt (installed m c n x) (files hash c n first last x).receipt =
      some x.receipt := openFile_stored hash c.receipt n.receipt first last x.receipt h₃
  constructor
  · simp only [outputs, write, put_free _ f₁, put_free _ s₂, put_free _ s₃, Option.bind_some]
    all_goals rfl
  · simp only [openImage, pages_roundtrip, select_tree, Option.bind_some, o₁, o₂, o₃]
    all_goals rfl

/-- An exact retry of all three uploads adopts the stored objects. -/
theorem retried (c : TableCodecs M S R) (n : Names) (m : Media) (x : Contents M S R)
    (h₁ : m n.material = some (c.material.encode x.material))
    (h₂ : m n.session = some (c.session.encode x.session))
    (h₃ : m n.receipt = some (c.receipt.encode x.receipt)) :
    write m (outputs c n x) = some m := by
  simp [write, outputs, put, h₁, h₂, h₃]

/-- Separating history. A stale or foreign object at a reserved name
refuses the whole write. Nothing is published over it. -/
theorem occupied (c : TableCodecs M S R) (n : Names) (m : Media) (x : Contents M S R)
    (old : Bytes) (held : m n.material = some old) (ne : old ≠ c.material.encode x.material) :
    write m (outputs c n x) = none := by
  simp [write, outputs, put, held, ne]

/-- Separating history. A torn material object, whose bytes no longer
hash to the published digest, withholds the whole image. -/
theorem torn (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (n : Names)
    (m : Media) (db through first last : Nat) (x : Contents M S R) (b : Bytes)
    (held : m n.material = some b) (wrong : hash b ≠ hash (c.material.encode x.material)) :
    openImage hash enc c (rootDigest hash enc (tree db through (files hash c n first last x)))
      (checkpointPages hash enc (tree db through (files hash c n first last x))) m = none := by
  have o : openFile hash c.material m (files hash c n first last x).material = none := by
    simp [openFile, files, fileOf, held, wrong]
  simp [openImage, pages_roundtrip, select_tree, o]

/-- A missing material object withholds the image as well. -/
theorem missing (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (n : Names)
    (m : Media) (db through first last : Nat) (x : Contents M S R)
    (absent : m n.material = none) :
    openImage hash enc c (rootDigest hash enc (tree db through (files hash c n first last x)))
      (checkpointPages hash enc (tree db through (files hash c n first last x))) m = none := by
  have o : openFile hash c.material m (files hash c n first last x).material = none := by
    simp [openFile, files, fileOf, absent]
  simp [openImage, pages_roundtrip, select_tree, o]

/-- Separating history. The provider swaps the session object into the
material name. Under digest binding of the two encodings, the image is
withheld rather than opened with the session bytes read as material. -/
theorem swappedStore (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (n : Names)
    (m : Media) (db through first last : Nat) (x : Contents M S R)
    (held : m n.material = some (c.session.encode x.session))
    (differ : c.session.encode x.session ≠ c.material.encode x.material)
    (binds : hash (c.session.encode x.session) = hash (c.material.encode x.material) →
      c.session.encode x.session = c.material.encode x.material) :
    openImage hash enc c (rootDigest hash enc (tree db through (files hash c n first last x)))
      (checkpointPages hash enc (tree db through (files hash c n first last x))) m = none :=
  torn hash enc c n m db through first last x _ held (fun same => differ (binds same))

/-- Separating history. Exchanging the material and session files between
their table slots changes the root under page digest injectivity, so a
published root never opens the exchanged catalog. -/
theorem swappedTables (hash : Bytes → Nat) (enc : Encoding) (db through : Nat) (fs : Files)
    (crypto : DigestInjective hash (checkpointPages hash enc (tree db through fs))
      (checkpointPages hash enc (tree db through fs.swap)))
    (different : fs.material ≠ fs.session) :
    rootDigest hash enc (tree db through fs) ≠ rootDigest hash enc (tree db through fs.swap) := by
  intro same
  have h := congrArg select (root_digest_binds hash enc _ _ crypto same)
  rw [select_tree, select_tree] at h
  exact different (Prod.mk.inj (Option.some.inj h)).1

/-- The receipt table of the second image is the packed projection of the
journal events through D. Every slot, including those of C and D, opens to
the compact row of the retained directory. -/
theorem receipts {A E : Type} (hash : Bytes → Nat) (enc : Encoding)
    (c : TableCodecs M S (Payload A E)) (n : Names)
    (d₁ : n.material ≠ n.session) (d₂ : n.material ≠ n.receipt) (d₃ : n.session ≠ n.receipt)
    (m : Media) (f₁ : m n.material = none) (f₂ : m n.session = none) (f₃ : m n.receipt = none)
    (db through first last : Nat) (material : M) (session : S)
    (fp : Core.Resolve.Retained.Request → Core.Digest)
    (es : List (Core.Resolve.Retained.Event A)) (effects : List E) :
    let x : Contents M S (Payload A E) := ⟨material, session, pack fp es effects⟩
    write m (outputs c n x) = some (installed m c n x) ∧
    openImage hash enc c (rootDigest hash enc (tree db through (files hash c n first last x)))
      (checkpointPages hash enc (tree db through (files hash c n first last x)))
      (installed m c n x) = some x ∧
    ∀ k, x.receipt.lookup k = ((RecoveredImage.directory (Core.Resolve.Retained.project es)).lookup k).map
      (RecoveredImage.Compact.project fp) := by
  intro x
  obtain ⟨w, o⟩ := written hash enc c n d₁ d₂ d₃ m f₁ f₂ f₃ db through first last x
  exact ⟨w, o, fun k => lookup_pack fp es effects k⟩

/-! Write, barrier and checked read. -/

/-- The writing node's staged view and the media that survive a crash. -/
structure Disk where
  durable : Media
  staged : Media

def Disk.keep (d : Disk) (m : Media) : Disk := ⟨d.durable, m⟩

/-- Create-only against the staged view. Nothing is durable yet. -/
def Disk.stage (d : Disk) (outs : List (Nat × Bytes)) : Option Disk :=
  (write d.staged outs).map d.keep

/-- The barrier acknowledges exactly the staged objects as durable. -/
def Disk.barrier (d : Disk) : Disk := ⟨d.staged, d.staged⟩

/-- A crash drops every staged object that no barrier acknowledged. -/
def Disk.crash (d : Disk) : Disk := ⟨d.durable, d.durable⟩

/-- What a reader holds after the register read: the boot its claim is
bound to, the root digest and the root pages. -/
structure Checked where
  boot : Nat
  root : Nat
  pages : CheckpointPages Nat

/-- The only reader of the second image after a restart. A claim from
another boot exposes nothing, even over the right bytes. -/
def checkedRead (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (current : Nat)
    (k : Checked) (d : Disk) : Option (Contents M S R) :=
  if k.boot = current then openImage hash enc c k.root k.pages d.durable else none

/-- Separating history. A stale boot is refused before any media access. -/
theorem staleBoot (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (current : Nat)
    (k : Checked) (d : Disk) (stale : k.boot ≠ current) :
    checkedRead hash enc c current k d = none := by
  unfold checkedRead
  rw [ite_eq_right stale]

/-- Separating history. The register still names the first image, a single
packed table. Its pages authenticate, but they do not select the three
tables of the second image, so nothing is exposed. -/
theorem staleRoot (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R)
    (current boot db through table : Nat) (f : File) (d : Disk) :
    checkedRead hash enc c current
      ⟨boot, rootDigest hash enc (CheckpointMaterial.tree db through table f),
        checkpointPages hash enc (CheckpointMaterial.tree db through table f)⟩ d = none := by
  have s : select (CheckpointMaterial.tree db through table f) = none := rfl
  unfold checkedRead
  split
  · simp [openImage, pages_roundtrip, s]
  · rfl

section Customer

variable {A E : Type} {hash : Bytes → Nat} {enc : Encoding} {c : TableCodecs M S (Payload A E)}

/-- The second image of the customer cycle. The reached root, its
database and cut are supplied by the settlement on the customer chain.
The root digest is not free: it is the digest of the catalog over the
three files these producers wrote. The receipt table is the packed
projection of the journal events through D, and four pairwise distinct
keys are present in the retained directory. -/
structure Customer (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S (Payload A E)) where
  db : Nat
  through : Nat
  first : Nat
  last : Nat
  names : Names
  contents : Contents M S (Payload A E)
  boot : Nat
  root : Writer.RootLife.RootId
  rooted : root = ⟨through, rootDigest hash enc (tree db through (files hash c names first last contents))⟩
  distinct : names.material ≠ names.session ∧ names.material ≠ names.receipt ∧
    names.session ≠ names.receipt
  versions : first ≤ last ∧ last ≤ through
  fp : Core.Resolve.Retained.Request → Core.Digest
  events : List (Core.Resolve.Retained.Event A)
  effects : List E
  packed : contents.receipt = pack fp events effects
  keys : List Core.Resolve.Retained.Slot
  four : keys.length = 4
  distinctKeys : keys.Pairwise fun a b => a ≠ b
  present : ∀ key ∈ keys, ∃ row,
    (RecoveredImage.directory (Core.Resolve.Retained.project events)).lookup key = some row

def Customer.catalog (k : Customer hash enc c) : Tree :=
  SecondImage.tree k.db k.through (files hash c k.names k.first k.last k.contents)

def Customer.checked (k : Customer hash enc c) : Checked :=
  ⟨k.boot, k.root.digest, checkpointPages hash enc k.catalog⟩

/-- Fresh object names: free in the staged view and on the durable media,
hence distinct from every object of the first image still held. -/
abbrev Customer.Fresh (k : Customer hash enc c) (d : Disk) : Prop :=
  (d.staged k.names.material = none ∧ d.staged k.names.session = none ∧
    d.staged k.names.receipt = none) ∧
  (d.durable k.names.material = none ∧ d.durable k.names.session = none ∧
    d.durable k.names.receipt = none)

theorem Customer.digest_eq (k : Customer hash enc c) :
    k.root.digest = rootDigest hash enc k.catalog :=
  congrArg Writer.RootLife.RootId.digest k.rooted

/-- The reached root is Own's root in the successor settlement opened at
the predecessor end `n = w.rs.lsn` with `k = apps.length` decisions and
groups of `a` and `b` files. Settlement accepts any digest. The customer
image fixes it to the digest of the catalog over the three written files,
and its cut to the settled head `n+k+a+3`, published at `n+k+a+b+5` and
covered at `n+k+a+b+6`. -/
theorem Customer.settled (k : Customer hash enc c) (w : Schedule.W)
    {apps : List Schedule.Decision} (a b : List Schedule.Table) (prior : Nat)
    (good : Schedule.Good w.rs) (wrote : apps ≠ [])
    (head : k.through = w.rs.lsn + apps.length + a.length + 3) :
    SuccessorFlush.Settlement w apps a b prior k.root.digest ∧
    k.root.through = w.rs.lsn + apps.length + a.length + 3 ∧
    k.root.digest = rootDigest hash enc k.catalog :=
  ⟨SuccessorFlush.settle w a b prior _ good wrote,
    (congrArg Writer.RootLife.RootId.through k.rooted).trans head, k.digest_eq⟩

/-- Root identity, table selection and persisted versions of the reached root. -/
theorem Customer.identity (k : Customer hash enc c) :
    k.root.through = k.through ∧ k.root.digest = rootDigest hash enc k.catalog ∧
    select k.catalog = some ((files hash c k.names k.first k.last k.contents).material,
      (files hash c k.names k.first k.last k.contents).session,
      (files hash c k.names k.first k.last k.contents).receipt) ∧
    (files hash c k.names k.first k.last k.contents).receipt.first = k.first ∧
    (files hash c k.names k.first k.last k.contents).receipt.last = k.last ∧
    k.first ≤ k.last ∧ k.last ≤ k.through :=
  ⟨congrArg Writer.RootLife.RootId.through k.rooted, k.digest_eq, select_tree _ _ _, rfl, rfl,
    k.versions.1, k.versions.2⟩

theorem Customer.avoids (k : Customer hash enc c) (d : Disk) (fresh : k.Fresh d) {j : Nat}
    {b : Bytes} (held : d.durable j = some b) :
    j ≠ k.names.material ∧ j ≠ k.names.session ∧ j ≠ k.names.receipt := by
  refine ⟨fun e => ?_, fun e => ?_, fun e => ?_⟩
  · subst e
    rw [fresh.2.1] at held
    cases held
  · subst e
    rw [fresh.2.2.1] at held
    cases held
  · subst e
    rw [fresh.2.2.2] at held
    cases held

/-- The checked read under the serving boot is the root-authenticated open
of the durable media. -/
theorem Customer.opens (k : Customer hash enc c) (d : Disk) :
    checkedRead hash enc c k.boot k.checked d =
      openImage hash enc c (rootDigest hash enc k.catalog) (checkpointPages hash enc k.catalog)
        d.durable := by
  unfold checkedRead
  rw [ite_eq_left (show k.checked.boot = k.boot from rfl)]
  exact congrArg (fun r => openImage hash enc c r (checkpointPages hash enc k.catalog) d.durable)
    k.digest_eq

/-- Each of the four keys reads the compact row of the retained directory. -/
theorem Customer.keyed (k : Customer hash enc c) (key : Core.Resolve.Retained.Slot)
    (mem : key ∈ k.keys) :
    ∃ row, (RecoveredImage.directory (Core.Resolve.Retained.project k.events)).lookup key =
        some row ∧
      k.contents.receipt.lookup key = some (RecoveredImage.Compact.project k.fp row) := by
  obtain ⟨row, h⟩ := k.present key mem
  have e := (congrArg (fun (p : Payload A E) => p.lookup key) k.packed).trans
    (lookup_pack k.fp k.events k.effects key)
  exact ⟨row, h, e.trans (congrArg (Option.map (RecoveredImage.Compact.project k.fp)) h)⟩

/-- Positive construction. Fresh names are staged exactly once, the barrier
makes them durable, and after a crash the checked read under the serving
boot returns the very contents the producers wrote. -/
theorem Customer.committed (k : Customer hash enc c) (d : Disk) (fresh : k.Fresh d) :
    d.stage (outputs c k.names k.contents) =
      some ⟨d.durable, installed d.staged c k.names k.contents⟩ ∧
    checkedRead hash enc c k.boot k.checked
      (Disk.barrier ⟨d.durable, installed d.staged c k.names k.contents⟩).crash =
      some k.contents := by
  obtain ⟨w, o⟩ := written hash enc c k.names k.distinct.1 k.distinct.2.1 k.distinct.2.2 d.staged
    fresh.1.1 fresh.1.2.1 fresh.1.2.2 k.db k.through k.first k.last k.contents
  refine ⟨congrArg (Option.map d.keep) w, ?_⟩
  rw [k.opens]
  exact o

/-- The publication precondition. The register may publish the reached
root only once the three encoded tables are on the durable media, that is
after the barrier acknowledged them. -/
abbrev Customer.Durable (k : Customer hash enc c) (d : Disk) : Prop :=
  d.durable k.names.material = some (c.material.encode k.contents.material) ∧
  d.durable k.names.session = some (c.session.encode k.contents.session) ∧
  d.durable k.names.receipt = some (c.receipt.encode k.contents.receipt)

/-- Any disk satisfying the publication precondition serves the contents
under the serving boot, whatever else it holds. -/
theorem Customer.durableRead (k : Customer hash enc c) (d : Disk) (h : k.Durable d) :
    checkedRead hash enc c k.boot k.checked d = some k.contents := by
  rw [k.opens]
  have o₁ : openFile hash c.material d.durable (files hash c k.names k.first k.last k.contents).material =
      some k.contents.material :=
    openFile_stored hash c.material k.names.material k.first k.last k.contents.material h.1
  have o₂ : openFile hash c.session d.durable (files hash c k.names k.first k.last k.contents).session =
      some k.contents.session :=
    openFile_stored hash c.session k.names.session k.first k.last k.contents.session h.2.1
  have o₃ : openFile hash c.receipt d.durable (files hash c k.names k.first k.last k.contents).receipt =
      some k.contents.receipt :=
    openFile_stored hash c.receipt k.names.receipt k.first k.last k.contents.receipt h.2.2
  simp only [openImage, Customer.catalog, pages_roundtrip, select_tree, Option.bind_some, o₁, o₂, o₃]
  all_goals rfl

/-- The barrier establishes the precondition and every later crash keeps it.
Publication after the barrier therefore stays servable across restarts. -/
theorem Customer.publishable (k : Customer hash enc c) (d : Disk) (_fresh : k.Fresh d) :
    k.Durable (Disk.barrier ⟨d.durable, installed d.staged c k.names k.contents⟩) ∧
    ∀ e : Disk, k.Durable e → k.Durable e.crash ∧
      checkedRead hash enc c k.boot k.checked e.crash = some k.contents := by
  refine ⟨⟨?_, ?_, ?_⟩, fun e h => ⟨h, k.durableRead e.crash h⟩⟩
  · show installed d.staged c k.names k.contents k.names.material = _
    unfold installed
    rw [place_other k.distinct.2.1, place_other k.distinct.1, place_same]
  · show installed d.staged c k.names k.contents k.names.session = _
    unfold installed
    rw [place_other k.distinct.2.2, place_same]
  · show installed d.staged c k.names k.contents k.names.receipt = _
    unfold installed
    rw [place_same]

/-- Separating history for the barrier. The same staged write, crashed
before its barrier, leaves the reserved names empty on the durable media.
Dropping the barrier premise alone turns `committed` into a withheld read.
A root published in this state is a fault, not a lawful state: it names
bytes no durable media holds, and only a fresh retry of the same producers
could make it servable. -/
theorem Customer.unbarriered (k : Customer hash enc c) (d : Disk) (fresh : k.Fresh d) :
    checkedRead hash enc c k.boot k.checked
      (Disk.crash ⟨d.durable, installed d.staged c k.names k.contents⟩) = none := by
  rw [k.opens]
  exact missing hash enc c k.names d.durable k.db k.through k.first k.last k.contents fresh.2.1

/-- The end-to-end interface for the register and cold replay consumers:
the staged disk, its barriered crash image serving the contents and four
keyed receipts, and the unbarriered crash image withholding. -/
theorem Customer.served (k : Customer hash enc c) (d : Disk) (fresh : k.Fresh d) :
    ∃ e : Disk, d.stage (outputs c k.names k.contents) = some e ∧
      checkedRead hash enc c k.boot k.checked e.barrier.crash = some k.contents ∧
      checkedRead hash enc c k.boot k.checked e.crash = none ∧
      ∀ key ∈ k.keys, ∃ row,
        (RecoveredImage.directory (Core.Resolve.Retained.project k.events)).lookup key =
          some row ∧
        k.contents.receipt.lookup key = some (RecoveredImage.Compact.project k.fp row) := by
  obtain ⟨w, o⟩ := k.committed d fresh
  exact ⟨_, w, o, k.unbarriered d fresh, k.keyed⟩

/-- Separating history. Missing material on the durable media withholds. -/
theorem Customer.missingRead (k : Customer hash enc c) (e : Disk)
    (absent : e.durable k.names.material = none) :
    checkedRead hash enc c k.boot k.checked e = none := by
  rw [k.opens]
  exact missing hash enc c k.names e.durable k.db k.through k.first k.last k.contents absent

/-- Separating history. Torn material bytes withhold the whole image. -/
theorem Customer.tornRead (k : Customer hash enc c) (e : Disk) (b : Bytes)
    (held : e.durable k.names.material = some b)
    (wrong : hash b ≠ hash (c.material.encode k.contents.material)) :
    checkedRead hash enc c k.boot k.checked e = none := by
  rw [k.opens]
  exact torn hash enc c k.names e.durable k.db k.through k.first k.last k.contents b held wrong

/-- Separating history. The session object stored under the material name
withholds under digest binding of the two encodings. -/
theorem Customer.swappedRead (k : Customer hash enc c) (e : Disk)
    (held : e.durable k.names.material = some (c.session.encode k.contents.session))
    (differ : c.session.encode k.contents.session ≠ c.material.encode k.contents.material)
    (binds : hash (c.session.encode k.contents.session) =
        hash (c.material.encode k.contents.material) →
      c.session.encode k.contents.session = c.material.encode k.contents.material) :
    checkedRead hash enc c k.boot k.checked e = none := by
  rw [k.opens]
  exact swappedStore hash enc c k.names e.durable k.db k.through k.first k.last k.contents held
    differ binds

/-- Separating history. The reached root is not the root of the catalog with
the material and session files exchanged. -/
theorem Customer.swappedRoot (k : Customer hash enc c)
    (crypto : DigestInjective hash (checkpointPages hash enc k.catalog)
      (checkpointPages hash enc
        (tree k.db k.through (files hash c k.names k.first k.last k.contents).swap)))
    (different : (files hash c k.names k.first k.last k.contents).material ≠
      (files hash c k.names k.first k.last k.contents).session) :
    k.root.digest ≠
      rootDigest hash enc (tree k.db k.through (files hash c k.names k.first k.last k.contents).swap) := by
  rw [k.digest_eq]
  exact swappedTables hash enc k.db k.through
    (files hash c k.names k.first k.last k.contents) crypto different

/-- Separating history. Stale bytes still staged at a reserved name, such
as an object of the first image, refuse the whole write. -/
theorem Customer.staleWrite (k : Customer hash enc c) (d : Disk) (old : Bytes)
    (held : d.staged k.names.material = some old)
    (ne : old ≠ c.material.encode k.contents.material) :
    d.stage (outputs c k.names k.contents) = none :=
  congrArg (Option.map d.keep) (occupied c k.names d.staged k.contents old held ne)

end Customer

#print axioms select_tree
#print axioms written
#print axioms retried
#print axioms occupied
#print axioms torn
#print axioms missing
#print axioms swappedStore
#print axioms swappedTables
#print axioms receipts
#print axioms staleBoot
#print axioms staleRoot
#print axioms Customer.settled
#print axioms Customer.identity
#print axioms Customer.avoids
#print axioms Customer.opens
#print axioms Customer.keyed
#print axioms Customer.committed
#print axioms Customer.durableRead
#print axioms Customer.publishable
#print axioms Customer.unbarriered
#print axioms Customer.served
#print axioms Customer.missingRead
#print axioms Customer.tornRead
#print axioms Customer.swappedRead
#print axioms Customer.swappedRoot
#print axioms Customer.staleWrite

end RTDB.System.Multi.SecondImage
