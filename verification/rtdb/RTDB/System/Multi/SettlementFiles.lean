import RTDB.System.Multi.SecondImage
import RTDB.System.Multi.NativeControl

set_option autoImplicit false

/-!
The two table files of one settlement or Own landing, tied to the keeper rows that publish them.

A landing group is what one flush appends before its root publication: the material table, then the
receipts table (keeper rows `n` and `n+1`). `SuccessorFlush.landing` lands a group of any files.
Each row's publication is derived, never supplied: typed content, its codec bytes, the file whose digest
is the hash of exactly those bytes (`SecondImage.fileOf`), and the single-output publication over the
flush window.
The same files are the material and receipt components of `SecondImage.files` (`agrees`).

`openGroup` is the only reader.
It takes the expected table pair from the reader's schema, the two rows in append order and the durable
media, and authenticates each object by the digest its row carries.
The bytes never witness their own validity: the digest a reader checks was fixed by the producer's content
when the row was written.
It refuses swapped rows (`swapped`), an object missing from the durable media (`incomplete`), an
upload that a crash dropped before its barrier (`unbarriered`) and torn bytes (`torn`).

Production order (R 8e75948).
`rust/crates/writer/src/pipeline/flush.rs:635` `CutUpload::upload` writes every table object and
returns only after each upload is acknowledged; this is the barrier of `SecondImage.Disk`.
`flush.rs:692` `TablePlan::prepare` then publishes each keyring (`keys.publish()`) and
`FileRecords::of` encodes one `CatalogPublish` entry per uploaded publication, in upload order, only
beside the objects put for it.
`flush.rs:1256` `commit_tables` rechecks the settled root, the pending cut, the catalog and erase marks
and the upload lease margin, then appends the entries as one group (`append_files`).
Rows `n` and `n+1` are therefore written only after both objects are durable (`landed`).
`flush.rs:1221` `seal_tip` builds the native Own cut, `FlushCut::Own { through_tx, seal }`, from the
writer's committed batch seal at the head; the keeper row carrying it is `SuccessorSettlement.ownSeal`.

The digest a reader checks always comes from the keeper row (the `Publish` output, like
`RootPublish.root` at `flush.rs:181`), never from the object name or the bytes.
`Persisted` is a premise about the media at read time, not a consequence of the upload.
An object the collector reclaimed after its upload claim lapsed (`commit_tables` refuses to append
inside `UPLOAD_COMMIT_MARGIN`, `flush.rs:1277`) is absent and the group is refused (`incomplete`).
`unbarriered` covers only objects that are not durable.
Durable objects whose acknowledgement was lost leave the writer's outcome unknown; it appends no row,
and a reader decides on the durable media alone.

Model divergence (b).
Production writes one L0 file and one `Publish` per table written since its last flush, in catalog
order, preceded by the stream-local `rtdb$batches` table when the cut freezes batches
(`rust/crates/writer/src/flush_cut.rs:94`, `:129`).
The fixed trace and this group abstract that set to two tables, material then receipts.
Sessions travel inside the receipts payload; no third file is published, and an object no row names
is never read (`onlyNamed`).
Not derived here: the production table set of the customer's two cuts, and the catalog decision that
admits each publication.
The keeper frame of a table row binds the table only through `Encoding.table`, which is not assumed
injective; `swappedFrame` separates swapped rows exactly when the two references differ.
-/

namespace RTDB.System.Multi.SettlementFiles

open RTDB.Repr.Catalog (File Publication)
open RTDB.Repr.Catalog.Pages (Bytes Codec)
open SecondImage (Media Disk fileOf openFile)
open ProducedSuffix (Control)

/-- One table of a landing: its catalog table, the reserved object name and its typed content. -/
structure Table (X : Type) where
  table : Nat
  name : Nat
  content : X

/-- The flush window of one landing: the table's flushed position, the cut it publishes through, and
the first and last persisted versions of its files. -/
structure Window where
  flushed : Nat
  upper : Nat
  first : Nat
  last : Nat

/-- One landing group in append order: material at `n`, receipts at `n+1`. -/
structure Group (M R : Type) where
  window : Window
  material : Table M
  receipts : Table R
  tables : material.table ≠ receipts.table
  names : material.name ≠ receipts.name

/-- The single-output publication a flush appends for one table of the group, in the production shape
(`rust/crates/writer/src/flush_cut.rs:149`): based at the cut, no inputs, the tail from the table's
flushed position to the cut, one output. -/
def publication (w : Window) (f : File) : Publication :=
  { base := w.upper
    inputs := []
    tail := some ⟨w.flushed, w.upper⟩
    outputs := [f]
    dropMarkersBelow := none
    absorbsErase := none }

/-- The only output of one table row, under the table the reader expects there. -/
def single (expected : Nat) (entry : Nat × Publication) : Option File :=
  if entry.1 = expected then
    match entry.2.outputs with
    | [f] => some f
    | _ => none
  else none

section Files

variable {M R : Type} (hash : Bytes → Nat) (cm : Codec M) (cr : Codec R)

def Table.bytes {X : Type} (codec : Codec X) (t : Table X) : Bytes := codec.encode t.content

def Group.materialFile (g : Group M R) : File :=
  fileOf hash g.material.name g.window.first g.window.last (g.material.bytes cm)

def Group.receiptsFile (g : Group M R) : File :=
  fileOf hash g.receipts.name g.window.first g.window.last (g.receipts.bytes cr)

def Group.materialEntry (g : Group M R) : Nat × Publication :=
  (g.material.table, publication g.window (g.materialFile hash cm))

def Group.receiptsEntry (g : Group M R) : Nat × Publication :=
  (g.receipts.table, publication g.window (g.receiptsFile hash cr))

/-- The rows in append order. -/
def Group.rows (g : Group M R) : (Nat × Publication) × (Nat × Publication) :=
  (g.materialEntry hash cm, g.receiptsEntry hash cr)

/-- The table pair a reader's schema expects, in append order. -/
def Group.ids (g : Group M R) : Nat × Nat := (g.material.table, g.receipts.table)

/-- The control bodies of rows `n` and `n+1`. -/
def Group.controls {S : Type} (g : Group M R) : List (Control S) :=
  [.table (g.materialEntry hash cm), .table (g.receiptsEntry hash cr)]

/-- The staged uploads, in upload order. -/
def Group.outputs (g : Group M R) : List (Nat × Bytes) :=
  [(g.material.name, g.material.bytes cm), (g.receipts.name, g.receipts.bytes cr)]

/-- Both objects hold the produced bytes on the media that survive a crash. -/
structure Group.Persisted (g : Group M R) (d : Disk) : Prop where
  material : d.durable g.material.name = some (g.material.bytes cm)
  receipts : d.durable g.receipts.name = some (g.receipts.bytes cr)

/-- The only reader of a landed group. The digests come from the rows, the bytes from the durable media. -/
def openGroup (ids : Nat × Nat) (rows : (Nat × Publication) × (Nat × Publication)) (d : Disk) :
    Option (M × R) :=
  (single ids.1 rows.1).bind fun a =>
    (single ids.2 rows.2).bind fun b =>
      (openFile hash cm d.durable a).bind fun x =>
        (openFile hash cr d.durable b).map fun y => (x, y)

/-- Provenance: each row names its table and exactly one output, the file of the produced bytes. -/
theorem provenance (g : Group M R) :
    g.controls (S := Unit) hash cm cr =
      [.table (g.material.table, publication g.window
          (fileOf hash g.material.name g.window.first g.window.last (cm.encode g.material.content))),
        .table (g.receipts.table, publication g.window
          (fileOf hash g.receipts.name g.window.first g.window.last (cr.encode g.receipts.content)))] ∧
    (g.materialEntry hash cm).2.outputs = [g.materialFile hash cm] ∧
    (g.receiptsEntry hash cr).2.outputs = [g.receiptsFile hash cr] ∧
    (g.materialFile hash cm).digest = hash (cm.encode g.material.content) ∧
    (g.receiptsFile hash cr).digest = hash (cr.encode g.receipts.content) :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- The group's files are the material and receipt files of the second image over the same names,
contents and versions. -/
theorem agrees {S : Type} (c : SecondImage.TableCodecs M S R) (n : SecondImage.Names)
    (x : SecondImage.Contents M S R) (g : Group M R)
    (materialName : g.material.name = n.material) (materialContent : g.material.content = x.material)
    (receiptName : g.receipts.name = n.receipt) (receiptContent : g.receipts.content = x.receipt) :
    g.materialFile hash c.material = (SecondImage.files hash c n g.window.first g.window.last x).material ∧
    g.receiptsFile hash c.receipt = (SecondImage.files hash c n g.window.first g.window.last x).receipt := by
  constructor
  · show fileOf hash g.material.name g.window.first g.window.last (c.material.encode g.material.content) =
      fileOf hash n.material g.window.first g.window.last (c.material.encode x.material)
    rw [materialName, materialContent]
  · show fileOf hash g.receipts.name g.window.first g.window.last (c.receipt.encode g.receipts.content) =
      fileOf hash n.receipt g.window.first g.window.last (c.receipt.encode x.receipt)
    rw [receiptName, receiptContent]

theorem single_material (g : Group M R) :
    single g.material.table (g.materialEntry hash cm) = some (g.materialFile hash cm) := by
  simp [single, Group.materialEntry, publication]

theorem single_receipts (g : Group M R) :
    single g.receipts.table (g.receiptsEntry hash cr) = some (g.receiptsFile hash cr) := by
  simp [single, Group.receiptsEntry, publication]

/-- A durable group opens to the produced contents. -/
theorem opens (g : Group M R) (d : Disk) (held : g.Persisted cm cr d) :
    openGroup hash cm cr g.ids (g.rows hash cm cr) d = some (g.material.content, g.receipts.content) := by
  have x : openFile hash cm d.durable (g.materialFile hash cm) = some g.material.content :=
    SecondImage.openFile_stored hash cm g.material.name g.window.first g.window.last g.material.content
      held.material
  have y : openFile hash cr d.durable (g.receiptsFile hash cr) = some g.receipts.content :=
    SecondImage.openFile_stored hash cr g.receipts.name g.window.first g.window.last g.receipts.content
      held.receipts
  simp [openGroup, Group.ids, Group.rows, single_material, single_receipts, x, y]

/-- Positive construction. Fresh reserved names are staged once, the barrier makes both durable,
and a crash after the barrier still opens the produced contents. -/
theorem landed (g : Group M R) (d : Disk)
    (freeMaterial : d.staged g.material.name = none) (freeReceipts : d.staged g.receipts.name = none) :
    ∃ e : Disk, d.stage (g.outputs cm cr) = some e ∧
      g.Persisted cm cr e.barrier ∧ g.Persisted cm cr e.barrier.crash ∧
      openGroup hash cm cr g.ids (g.rows hash cm cr) e.barrier.crash =
        some (g.material.content, g.receipts.content) := by
  have free : SecondImage.place d.staged g.material.name (g.material.bytes cm) g.receipts.name = none := by
    rw [SecondImage.place_other (Ne.symm g.names)]
    exact freeReceipts
  let staged := SecondImage.place (SecondImage.place d.staged g.material.name (g.material.bytes cm))
    g.receipts.name (g.receipts.bytes cr)
  have heldMaterial : staged g.material.name = some (g.material.bytes cm) := by
    show SecondImage.place (SecondImage.place d.staged g.material.name (g.material.bytes cm))
      g.receipts.name (g.receipts.bytes cr) g.material.name = _
    rw [SecondImage.place_other g.names, SecondImage.place_same]
  have heldReceipts : staged g.receipts.name = some (g.receipts.bytes cr) :=
    SecondImage.place_same _ _ _
  have held : g.Persisted cm cr (d.keep staged).barrier := ⟨heldMaterial, heldReceipts⟩
  refine ⟨d.keep staged, ?_, held, held, opens hash cm cr g _ held⟩
  simp [SecondImage.Disk.stage, Group.outputs, SecondImage.write, SecondImage.put_free _ freeMaterial,
    SecondImage.put_free _ free, staged]

theorem openFile_some {X : Type} (codec : Codec X) {m : Media} {f : File} {v : X}
    (h : openFile hash codec m f = some v) :
    ∃ b, m f.name = some b ∧ hash b = f.digest ∧ codec.decode b = some v := by
  unfold SecondImage.openFile at h
  cases held : m f.name with
  | none =>
    rw [held] at h
    simp at h
  | some b =>
    rw [held] at h
    by_cases same : hash b = f.digest
    · exact ⟨b, rfl, same, by simpa [same] using h⟩
    · simp [same] at h

/-- An opened group was authenticated: both objects are on the durable media, their bytes hash to
the digests the rows carry, and they decode to what was returned. -/
theorem authenticated (g : Group M R) (d : Disk) {x : M} {y : R}
    (opened : openGroup hash cm cr g.ids (g.rows hash cm cr) d = some (x, y)) :
    (∃ b, d.durable g.material.name = some b ∧ hash b = hash (g.material.bytes cm) ∧
      cm.decode b = some x) ∧
    (∃ b, d.durable g.receipts.name = some b ∧ hash b = hash (g.receipts.bytes cr) ∧
      cr.decode b = some y) := by
  simp only [openGroup, Group.ids, Group.rows, single_material, single_receipts,
    Option.bind_some] at opened
  cases hx : openFile hash cm d.durable (g.materialFile hash cm) with
  | none => simp [hx] at opened
  | some x' =>
    cases hy : openFile hash cr d.durable (g.receiptsFile hash cr) with
    | none => simp [hx, hy] at opened
    | some y' =>
      simp [hx, hy] at opened
      obtain ⟨rfl, rfl⟩ := opened
      obtain ⟨b, b₁, b₂, b₃⟩ := openFile_some hash cm hx
      obtain ⟨c, c₁, c₂, c₃⟩ := openFile_some hash cr hy
      exact ⟨⟨b, b₁, b₂, b₃⟩, ⟨c, c₁, c₂, c₃⟩⟩

/-- Separating history. Incomplete persistence: an object absent from the durable media withholds
the whole group. -/
theorem incomplete (g : Group M R) (d : Disk)
    (absent : d.durable g.material.name = none ∨ d.durable g.receipts.name = none) :
    openGroup hash cm cr g.ids (g.rows hash cm cr) d = none := by
  cases h : openGroup hash cm cr g.ids (g.rows hash cm cr) d with
  | none => rfl
  | some p =>
    obtain ⟨x, y⟩ := p
    obtain ⟨⟨b, hb, _⟩, ⟨c, hc, _⟩⟩ := authenticated hash cm cr g d h
    rcases absent with a | a
    · rw [a] at hb
      cases hb
    · rw [a] at hc
      cases hc

/-- Separating history. The writer staged both objects but crashed before the barrier. The rows
cannot be read over what survived. -/
theorem unbarriered (g : Group M R) (d e : Disk) (staged : d.stage (g.outputs cm cr) = some e)
    (absent : d.durable g.material.name = none ∨ d.durable g.receipts.name = none) :
    openGroup hash cm cr g.ids (g.rows hash cm cr) e.crash = none := by
  unfold SecondImage.Disk.stage at staged
  cases w : SecondImage.write d.staged (g.outputs cm cr) with
  | none =>
    rw [w] at staged
    simp at staged
  | some m =>
    rw [w] at staged
    simp only [Option.map_some, Option.some.injEq] at staged
    subst staged
    exact incomplete hash cm cr g _ absent

/-- Separating history. Torn or foreign bytes at the material name do not hash to the row's digest
and withhold the group. A reader that took the digest from the bytes would have accepted them. -/
theorem torn (g : Group M R) (d : Disk) (b : Bytes) (held : d.durable g.material.name = some b)
    (wrong : hash b ≠ hash (g.material.bytes cm)) :
    openGroup hash cm cr g.ids (g.rows hash cm cr) d = none := by
  cases h : openGroup hash cm cr g.ids (g.rows hash cm cr) d with
  | none => rfl
  | some p =>
    obtain ⟨x, y⟩ := p
    obtain ⟨⟨b', hb, same, _⟩, _⟩ := authenticated hash cm cr g d h
    rw [held] at hb
    cases hb
    exact absurd same wrong

/-- Separating history. The rows appended in the other order are refused before any media access. -/
theorem swapped (g : Group M R) (d : Disk) :
    openGroup hash cm cr g.ids (g.rows hash cm cr).swap d = none := by
  have refused : single g.material.table (g.receiptsEntry hash cr) = none := by
    simp [single, Group.receiptsEntry, Ne.symm g.tables]
  simp [openGroup, Group.ids, Group.rows, Prod.swap, refused]

/-- The reader looks at no object but the two its rows name. A further object on the media, such as a
session file that no row publishes, is never opened and cannot change the result. -/
theorem onlyNamed (g : Group M R) (d₁ d₂ : Disk)
    (material : d₁.durable g.material.name = d₂.durable g.material.name)
    (receipts : d₁.durable g.receipts.name = d₂.durable g.receipts.name) :
    openGroup hash cm cr g.ids (g.rows hash cm cr) d₁ = openGroup hash cm cr g.ids (g.rows hash cm cr) d₂ := by
  have x : openFile hash cm d₁.durable (g.materialFile hash cm) =
      openFile hash cm d₂.durable (g.materialFile hash cm) := by
    unfold SecondImage.openFile
    rw [show (g.materialFile hash cm).name = g.material.name from rfl, material]
  have y : openFile hash cr d₁.durable (g.receiptsFile hash cr) =
      openFile hash cr d₂.durable (g.receiptsFile hash cr) := by
    unfold SecondImage.openFile
    rw [show (g.receiptsFile hash cr).name = g.receipts.name from rfl, receipts]
  simp only [openGroup, Group.ids, Group.rows, single_material, single_receipts, Option.bind_some, x, y]

end Files

/-! ## The keeper rows of a group -/

section Frames

variable {M R V : Type} (hash : Bytes → Nat) (cm : Codec M) (cr : Codec R)
  (e : NativeControl.Encoding V)

/-- Row `n`: the material publication, linked to the row before it. -/
def Group.first (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) : Core.Framed V :=
  NativeControl.frame e n prev (.table (g.materialEntry hash cm))

/-- Row `n+1`: the receipts publication, linked to row `n`. -/
def Group.second (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) : Core.Framed V :=
  NativeControl.frame e (n + 1) (some (g.first hash cm e n prev)) (.table (g.receiptsEntry hash cr))

/-- Owner evidence for the two rows of one production trace. -/
def Group.owners (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) : NativeControl.Owners V :=
  fun p =>
    if p = n then some (prev, .table (g.materialEntry hash cm))
    else if p = n + 1 then some (some (g.first hash cm e n prev), .table (g.receiptsEntry hash cr))
    else none

theorem effects (g : Group M R) :
    NativeControl.effect (V := V) (.table (g.materialEntry hash cm)) =
      .material (.catalog (.publication (g.materialEntry hash cm).2)) ∧
    NativeControl.effect (V := V) (.table (g.receiptsEntry hash cr)) =
      .material (.catalog (.publication (g.receiptsEntry hash cr).2)) :=
  ⟨rfl, rfl⟩

/-- The two keeper rows read back, through the retained control codec, as the catalog publications
of exactly the group's files, at their versions. -/
theorem interpreted {A : Type} (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) (v w : Nat) :
    (NativeControl.recordCodec (A := A) e (g.owners hash cm cr e n prev)).interpret v
        (g.first hash cm e n prev) =
      some (.control v (NativeControl.effect (V := V) (.table (g.materialEntry hash cm)))) ∧
    (NativeControl.recordCodec (A := A) e (g.owners hash cm cr e n prev)).interpret w
        (g.second hash cm cr e n prev) =
      some (.control w (NativeControl.effect (V := V) (.table (g.receiptsEntry hash cr)))) :=
  ⟨NativeControl.interpret e _ n v prev _ (by simp [Group.owners]),
    NativeControl.interpret e _ (n + 1) w _ _ (by simp [Group.owners])⟩

/-- Separating history at the keeper. Under distinct table references, the receipts publication
written at row `n` is not the material row the owner evidence accepts there. -/
theorem swappedFrame (g : Group M R) (n : Nat) (prev : NativeControl.Slot V)
    (apart : e.table g.material.table ≠ e.table g.receipts.table) :
    NativeControl.frame e n prev (.table (g.receiptsEntry hash cr)) ≠ g.first hash cm e n prev := by
  intro same
  have h := congrArg (fun f : Core.Framed V => match f.stored.entry with
    | .publish p => p.table
    | _ => e.table 0) same
  exact apart h.symm

end Frames

/-! ## Physically held rows

A reader after a restart holds keeper frames, not owner evidence.
A table frame carries the publication's table reference and, for its one output, the object name and
`Encoding.fileDigest` of the file digest (`NativeControl.publication`).
`openFrames` reads exactly that: the object a frame names, under the table reference the reader's
schema expects, authenticated on the durable media against the digest in the frame.

The customer encoding maps every table to one reference (`RecurrentCustomer.encoding`), so the table
check alone does not separate swapped rows (`refBlind`).
Swapped rows are then refused by codec separation, a local premise on the two concrete encodings
(`swappedByCodec`); with distinct references they are refused by the table check (`swappedByTable`).
Authentication is up to collisions of `fileDigest ∘ hash` on the concrete bytes read (`tornFrame`).
-/

section Physical

variable {M R V : Type} (hash : Bytes → Nat) (cm : Codec M) (cr : Codec R)
  (e : NativeControl.Encoding V)

/-- The single object a physical table frame publishes, under the table reference the reader expects. -/
def framedObject (expected : Core.TableRef) (f : Core.Framed V) : Option Core.ObjectRef :=
  match f.stored.entry with
  | .publish p =>
    if p.table = expected then
      match p.outputs with
      | [o] => some o
      | _ => none
    else none
  | _ => none

/-- Open one published object: the encoding's domain, the bytes at its name on the given media, and the
digest exactly as the frame records it. -/
def openObject {X : Type} (codec : Codec X) (m : Media) (o : Core.ObjectRef) : Option X :=
  if o.name.incarnation = e.domain then
    (m o.name.seq).bind fun bytes =>
      if e.fileDigest (hash bytes) = o.digest then codec.decode bytes else none
  else none

/-- The reader over two physically held keeper rows and the durable media. -/
def openFrames (refs : Core.TableRef × Core.TableRef) (first second : Option (Core.Framed V))
    (d : Disk) : Option (M × R) :=
  match first, second with
  | some a, some b =>
    (framedObject refs.1 a).bind fun x =>
      (framedObject refs.2 b).bind fun y =>
        (openObject hash e cm d.durable x).bind fun u =>
          (openObject hash e cr d.durable y).map fun v => (u, v)
  | _, _ => none

/-- The table references the reader's schema expects, in append order. -/
def Group.refs (g : Group M R) : Core.TableRef × Core.TableRef :=
  (e.table g.material.table, e.table g.receipts.table)

def Group.materialObject (g : Group M R) : Core.ObjectRef :=
  ⟨⟨e.domain, g.material.name⟩, e.fileDigest (hash (cm.encode g.material.content))⟩

def Group.receiptsObject (g : Group M R) : Core.ObjectRef :=
  ⟨⟨e.domain, g.receipts.name⟩, e.fileDigest (hash (cr.encode g.receipts.content))⟩

/-- The frame at `n` names the material object, the one at `n+1` the receipts object. -/
theorem framedObjects (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) :
    framedObject (e.table g.material.table) (g.first hash cm e n prev) =
      some (g.materialObject hash cm e) ∧
    framedObject (e.table g.receipts.table) (g.second hash cm cr e n prev) =
      some (g.receiptsObject hash cr e) := by
  constructor
  · simp [framedObject, Group.first, NativeControl.frame, NativeControl.entry, NativeControl.publication,
      Group.materialEntry, Group.materialFile, Group.materialObject, publication, SecondImage.fileOf,
      Table.bytes]
  · simp [framedObject, Group.second, NativeControl.frame, NativeControl.entry, NativeControl.publication,
      Group.receiptsEntry, Group.receiptsFile, Group.receiptsObject, publication, SecondImage.fileOf,
      Table.bytes]

theorem openObject_held {X : Type} (codec : Codec X) (m : Media) (name : Nat) (v : X)
    (held : m name = some (codec.encode v)) :
    openObject hash e codec m ⟨⟨e.domain, name⟩, e.fileDigest (hash (codec.encode v))⟩ = some v := by
  simp [openObject, held, codec.decode_encode]

/-- Positive construction. The two held frames and the durable media open the produced contents. -/
theorem framesOpen (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) (d : Disk)
    (held : g.Persisted cm cr d) :
    openFrames hash cm cr e (g.refs e) (some (g.first hash cm e n prev))
        (some (g.second hash cm cr e n prev)) d =
      some (g.material.content, g.receipts.content) := by
  obtain ⟨a, b⟩ := framedObjects hash cm cr e g n prev
  have x : openObject hash e cm d.durable (g.materialObject hash cm e) = some g.material.content :=
    openObject_held hash e cm d.durable g.material.name g.material.content held.material
  have y : openObject hash e cr d.durable (g.receiptsObject hash cr e) = some g.receipts.content :=
    openObject_held hash e cr d.durable g.receipts.name g.receipts.content held.receipts
  simp only [openFrames, Group.refs, a, b, x, y, Option.bind_some, Option.map_some]

/-- Separating history. Incomplete persistence withholds the held rows. -/
theorem framesIncomplete (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) (d : Disk)
    (absent : d.durable g.material.name = none ∨ d.durable g.receipts.name = none) :
    openFrames hash cm cr e (g.refs e) (some (g.first hash cm e n prev))
        (some (g.second hash cm cr e n prev)) d = none := by
  obtain ⟨a, b⟩ := framedObjects hash cm cr e g n prev
  simp only [openFrames, Group.refs, a, b, Option.bind_some]
  rcases absent with gone | gone
  · have x : openObject hash e cm d.durable (g.materialObject hash cm e) = none := by
      simp [openObject, Group.materialObject, gone]
    rw [x]
    rfl
  · have y : openObject hash e cr d.durable (g.receiptsObject hash cr e) = none := by
      simp [openObject, Group.receiptsObject, gone]
    rw [y]
    generalize openObject hash e cm d.durable (g.materialObject hash cm e) = x
    cases x <;> rfl

/-- Separating history. Bytes at the material name whose digest under the encoding differs from the
frame's are refused. The premise is local to the two concrete byte strings. -/
theorem tornFrame (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) (d : Disk) (b : Bytes)
    (held : d.durable g.material.name = some b)
    (wrong : e.fileDigest (hash b) ≠ e.fileDigest (hash (cm.encode g.material.content))) :
    openFrames hash cm cr e (g.refs e) (some (g.first hash cm e n prev))
        (some (g.second hash cm cr e n prev)) d = none := by
  obtain ⟨a, b'⟩ := framedObjects hash cm cr e g n prev
  have x : openObject hash e cm d.durable (g.materialObject hash cm e) = none := by
    simp [openObject, Group.materialObject, held, wrong]
  simp only [openFrames, Group.refs, a, b', Option.bind_some]
  rw [x]
  rfl

/-- The receipts row written first: frame `n` carries the receipts publication, `n+1` the material one. -/
def Group.swappedFirst (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) : Core.Framed V :=
  NativeControl.frame e n prev (.table (g.receiptsEntry hash cr))

def Group.swappedSecond (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) : Core.Framed V :=
  NativeControl.frame e (n + 1) (some (g.swappedFirst hash cr e n prev)) (.table (g.materialEntry hash cm))

/-- Separating history. With one table reference for both tables, the table check alone admits the
swapped row at `n` and names the receipts object under the material expectation. -/
theorem refBlind (g : Group M R) (n : Nat) (prev : NativeControl.Slot V)
    (same : e.table g.material.table = e.table g.receipts.table) :
    framedObject (e.table g.material.table) (g.swappedFirst hash cr e n prev) =
      some (g.receiptsObject hash cr e) := by
  simp [framedObject, Group.swappedFirst, NativeControl.frame, NativeControl.entry,
    NativeControl.publication, Group.receiptsEntry, Group.receiptsFile, Group.receiptsObject, publication,
    SecondImage.fileOf, Table.bytes, same]

/-- Separating history. With distinct references the swapped rows are refused by the table check. -/
theorem swappedByTable (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) (d : Disk)
    (apart : e.table g.material.table ≠ e.table g.receipts.table) :
    openFrames hash cm cr e (g.refs e) (some (g.swappedFirst hash cr e n prev))
        (some (g.swappedSecond hash cm cr e n prev)) d = none := by
  have a : framedObject (e.table g.material.table) (g.swappedFirst hash cr e n prev) = none := by
    simp [framedObject, Group.swappedFirst, NativeControl.frame, NativeControl.entry,
      NativeControl.publication, Group.receiptsEntry, Ne.symm apart]
  simp only [openFrames, Group.refs, a]
  rfl

/-- Separating history. Under one table reference, the swapped rows are refused because the material
codec does not decode the receipts encoding. The premise is local to that one byte string. -/
theorem swappedByCodec (g : Group M R) (n : Nat) (prev : NativeControl.Slot V) (d : Disk)
    (held : g.Persisted cm cr d) (same : e.table g.material.table = e.table g.receipts.table)
    (separated : cm.decode (cr.encode g.receipts.content) = none) :
    openFrames hash cm cr e (g.refs e) (some (g.swappedFirst hash cr e n prev))
        (some (g.swappedSecond hash cm cr e n prev)) d = none := by
  have a := refBlind hash cr e g n prev same
  have x : openObject hash e cm d.durable (g.receiptsObject hash cr e) = none := by
    have r : d.durable g.receipts.name = some (cr.encode g.receipts.content) := held.receipts
    simp [openObject, Group.receiptsObject, r, separated]
  simp only [openFrames, Group.refs, a, Option.bind_some]
  rw [x]
  generalize framedObject (e.table g.receipts.table) (g.swappedSecond hash cm cr e n prev) = y
  cases y <;> rfl

end Physical

/-! ## The Own group of a second image -/

section Customer

variable {M S A E : Type} {hash : Bytes → Nat} {enc : CheckpointMaterial.Encoding}
  {c : SecondImage.TableCodecs M S (CheckpointMaterial.Payload A E)}

/-- The Own group of a second image: the material file under catalog table 1 and the receipt file
under table 3 (the table identities of `SecondImage.tree`), with the image's names, contents and
versions, published through the image's cut from the tables' flushed position.
The session file is in no group. -/
def ofCustomer (k : SecondImage.Customer hash enc c) (flushed : Nat) :
    Group M (CheckpointMaterial.Payload A E) where
  window := ⟨flushed, k.through, k.first, k.last⟩
  material := ⟨1, k.names.material, k.contents.material⟩
  receipts := ⟨3, k.names.receipt, k.contents.receipt⟩
  tables := by
    change (1 : Nat) ≠ 3
    decide
  names := k.distinct.2.1

/-- The group's two files are the image's material and receipt files. -/
theorem ofCustomer_agrees (k : SecondImage.Customer hash enc c) (flushed : Nat) :
    (ofCustomer k flushed).materialFile hash c.material =
      (SecondImage.files hash c k.names k.first k.last k.contents).material ∧
    (ofCustomer k flushed).receiptsFile hash c.receipt =
      (SecondImage.files hash c k.names k.first k.last k.contents).receipt :=
  agrees hash c k.names k.contents (ofCustomer k flushed) rfl rfl rfl rfl

end Customer

end RTDB.System.Multi.SettlementFiles
