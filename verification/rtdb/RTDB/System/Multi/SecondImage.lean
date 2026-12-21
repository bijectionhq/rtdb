import RTDB.System.Multi.CheckpointMaterial

set_option autoImplicit false

/-!
The second physical image of the customer cycle. After A, B, C and D the
successor flush writes three table files, material, session and receipt,
into reserved names on create-only media and publishes one catalog root
over them. The receipt table is the packed compact projection of the
journal events through D. Opening reads only the root-authenticated tree
and the named objects, and rejects a torn, swapped, missing or occupied
file before any table content is exposed.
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

#print axioms select_tree
#print axioms written
#print axioms retried
#print axioms occupied
#print axioms torn
#print axioms missing
#print axioms swappedStore
#print axioms swappedTables
#print axioms receipts

end RTDB.System.Multi.SecondImage
