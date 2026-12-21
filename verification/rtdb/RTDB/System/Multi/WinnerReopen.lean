import RTDB.System.Multi.SecondImage
import RTDB.System.Multi.RootPublication

set_option autoImplicit false

/-!
The winning second image after a crash, reopened by a later boot.

`SecondImage.Customer` writes three table files under fresh names, makes
them durable at the barrier and computes the catalog root over them. This
module adds the two pieces of durable state that a cold reader actually
consults and that `SecondImage` leaves implicit: the register slot of the
database at the image's cut, and the boot of the reader.

The register is the first-promoted-wins `RecoveredImage.Register`. The only
installer, `install`, takes the barrier evidence `Customer.Durable`
as an argument. A crash keeps the durable media and the register and drops
every staged object. The reader of a later boot builds its claim from the
register winner under its own boot and then runs `checkedRead`. The writer's
boot is never reused, and the reader's boot never enters the image's
identity.

Three predicates stay distinct. `Computed` is the root digest over the
files, `Installed` is the barrier together with the register winner, and
`Readable` is a successful checked read by a given boot over the pages the
store returns. Computed never implies installed, and installed implies
readable only under custody of the root pages.

Rejections: a crash before the barrier can be installed by no register and
reads nothing; an earlier winner keeps the slot; the first image's root
selects no three-table catalog; a missing or torn table withholds the whole
image; the writer's claim reused by another boot reads nothing.
-/

namespace RTDB.System.Multi.WinnerReopen

open RTDB.Repr.Catalog.Pages (Bytes CheckpointPages DigestInjective rootDigest checkpointPages
  pages_roundtrip restore_bound)
open RTDB.System.Multi.CheckpointMaterial (Encoding Payload)
open RTDB.System.Multi.SecondImage (TableCodecs Contents Disk Checked Customer checkedRead
  openImage installed outputs files tree select select_tree)
open RTDB.System.Multi.RecoveredImage (Register)

variable {M S R : Type}

/-- What a cold restart finds: the media of the disk and the register.
Staged objects that no barrier acknowledged are not part of it. -/
structure Survivor where
  disk : Disk
  register : Register Nat

/-- A crash keeps the register and the durable media only. -/
def Survivor.crash (s : Survivor) : Survivor := ⟨s.disk.crash, s.register⟩

/-- The reader of boot `boot`. Its claim is the register winner read under
this boot. The root pages are whatever the store returns for that root:
they are authenticated against the winner digest, never trusted. -/
def reopen (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (boot : Nat)
    (s : Survivor) (pages : CheckpointPages Nat) : Option (Contents M S R) :=
  s.register.winner.bind fun root => checkedRead hash enc c boot ⟨boot, root, pages⟩ s.disk

/-- A claim built under the reading boot passes the boot check. -/
theorem read_current (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R)
    (boot root : Nat) (pages : CheckpointPages Nat) (d : Disk) :
    checkedRead hash enc c boot ⟨boot, root, pages⟩ d = openImage hash enc c root pages d.durable := by
  unfold checkedRead
  exact if_pos rfl

theorem reopen_winner (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (boot : Nat)
    {s : Survivor} {root : Nat} (pages : CheckpointPages Nat) (won : s.register.winner = some root) :
    reopen hash enc c boot s pages = openImage hash enc c root pages s.disk.durable := by
  unfold reopen
  rw [won, Option.bind_some]
  exact read_current hash enc c boot root pages s.disk

/-- An empty register slot exposes nothing to any boot. -/
theorem unregistered (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (boot : Nat)
    {s : Survivor} (pages : CheckpointPages Nat) (empty : s.register.winner = none) :
    reopen hash enc c boot s pages = none := by
  unfold reopen
  rw [empty, Option.bind_none]

/-- Stale winner. The register still names the first image, one packed
table. Its own pages authenticate, yet they select no three-table catalog,
so a later boot reads nothing. -/
theorem staleWinner (hash : Bytes → Nat) (enc : Encoding) (c : TableCodecs M S R) (boot : Nat)
    {s : Survivor} (db through table : Nat) (f : RTDB.Repr.Catalog.File)
    (won : s.register.winner = some (rootDigest hash enc (CheckpointMaterial.tree db through table f))) :
    reopen hash enc c boot s (checkpointPages hash enc (CheckpointMaterial.tree db through table f)) =
      none := by
  rw [reopen_winner hash enc c boot _ won, ← read_current hash enc c boot]
  exact SecondImage.staleRoot hash enc c boot boot db through table f s.disk

section Customer

variable {A E : Type} {hash : Bytes → Nat} {enc : Encoding} {c : TableCodecs M S (Payload A E)}

/-- The only installer. It takes the barrier evidence: the register may
name the root only once the three encoded tables are on the durable media. -/
def install (k : Customer hash enc c) (r : Register Nat) (d : Disk)
    (_durable : k.Durable d) : Register Nat :=
  r.add k.root.digest true

abbrev Computed (k : Customer hash enc c) : Prop :=
  k.root.digest = rootDigest hash enc k.catalog

structure Installed (k : Customer hash enc c) (s : Survivor) : Prop where
  durable : k.Durable s.disk
  winner : s.register.winner = some k.root.digest

abbrev Readable (k : Customer hash enc c) (boot : Nat) (s : Survivor)
    (pages : CheckpointPages Nat) : Prop :=
  reopen hash enc c boot s pages = some k.contents

/-- The opened second image as a later boot holds it: the register selects
this image's root and the checked read under that boot returns its contents. -/
structure Reopened (k : Customer hash enc c) (boot : Nat) (s : Survivor)
    (pages : CheckpointPages Nat) : Prop where
  winner : s.register.winner = some k.root.digest
  read : Readable k boot s pages

theorem computed (k : Customer hash enc c) : Computed k := k.digest_eq

/-- The survivor of the lawful order: stage, barrier, install, crash. -/
def after (k : Customer hash enc c) (d : Disk) (r : Register Nat) : Survivor :=
  ⟨(Disk.barrier ⟨d.durable, installed d.staged c k.names k.contents⟩).crash, r.add k.root.digest true⟩

theorem installs (k : Customer hash enc c) {r : Register Nat} (free : r.winner = none)
    (d : Disk) (durable : k.Durable d) :
    (install k r d durable).winner = some k.root.digest := by
  simp [install, Register.add, free]

/-- Installation survives every later crash: the barrier evidence is about
the durable media, and the register is durable. -/
theorem Installed.crash {k : Customer hash enc c} {s : Survivor} (h : Installed k s) :
    Installed k s.crash :=
  ⟨h.durable, h.winner⟩

/-- Installed and root-page custody give a readable image under any boot. -/
theorem Installed.readable {k : Customer hash enc c} {s : Survivor} (h : Installed k s)
    (boot : Nat) : Readable k boot s (checkpointPages hash enc k.catalog) := by
  show reopen hash enc c boot s (checkpointPages hash enc k.catalog) = some k.contents
  rw [reopen_winner hash enc c boot _ h.winner, k.digest_eq]
  have read := k.durableRead s.disk h.durable
  rw [k.opens] at read
  exact read

/-- Safety without page custody. Whatever pages the store returns for the
winner root, under digest binding local to those pages and the published
ones, the read either withholds or returns exactly this image's contents. -/
theorem Installed.safe {k : Customer hash enc c} {s : Survivor} (h : Installed k s)
    (boot : Nat) (pages : CheckpointPages Nat)
    (binds : DigestInjective hash (checkpointPages hash enc k.catalog) pages) :
    reopen hash enc c boot s pages = none ∨ reopen hash enc c boot s pages = some k.contents := by
  rw [reopen_winner hash enc c boot _ h.winner, k.digest_eq]
  have read := k.durableRead s.disk h.durable
  rw [k.opens] at read
  unfold openImage at read ⊢
  rw [pages_roundtrip] at read
  cases restored : RTDB.Repr.Catalog.Pages.restore hash enc (rootDigest hash enc k.catalog) pages with
  | none =>
    left
    rfl
  | some t =>
    right
    have same : t = k.catalog := restore_bound hash enc k.catalog pages binds restored
    subst same
    exact read

/-- The catalog a later boot restores at the winner root is this image's
catalog, whatever pages the store returned. No independent choice of root
or catalog is available. -/
theorem selected (k : Customer hash enc c) (pages : CheckpointPages Nat)
    {t : CheckpointMaterial.Tree}
    (binds : DigestInjective hash (checkpointPages hash enc k.catalog) pages)
    (restored : RTDB.Repr.Catalog.Pages.restore hash enc k.root.digest pages = some t) :
    t = k.catalog ∧ select t = some ((files hash c k.names k.first k.last k.contents).material,
      (files hash c k.names k.first k.last k.contents).session,
      (files hash c k.names k.first k.last k.contents).receipt) := by
  rw [k.digest_eq] at restored
  have same : t = k.catalog := restore_bound hash enc k.catalog pages binds restored
  subst same
  exact ⟨rfl, select_tree k.db k.through (files hash c k.names k.first k.last k.contents)⟩

/-- Positive construction. Fresh names are staged, the barrier makes them
durable, the register installs the root into a free slot, the node crashes,
and any later boot reopens exactly the written contents. The reading boot
is arbitrary and unrelated to `k.boot`. -/
theorem reopened (k : Customer hash enc c) (d : Disk) (fresh : k.Fresh d)
    {r : Register Nat} (free : r.winner = none) (boot : Nat) :
    d.stage (outputs c k.names k.contents) =
      some ⟨d.durable, installed d.staged c k.names k.contents⟩ ∧
    Installed k (after k d r) ∧
    Reopened k boot (after k d r) (checkpointPages hash enc k.catalog) := by
  have staged := (k.committed d fresh).1
  have durable := (k.publishable d fresh).1
  have won : (r.add k.root.digest true).winner = some k.root.digest :=
    installs k free (Disk.barrier ⟨d.durable, installed d.staged c k.names k.contents⟩) durable
  have inst : Installed k (after k d r) := ⟨durable, won⟩
  exact ⟨staged, inst, ⟨won, inst.readable boot⟩⟩

/-- The receipts a later boot reads: each of the four keys opens to the
compact row of the retained directory of the journal events. This is the
input of `RecoveredRetry.Compact.retry`. -/
theorem Reopened.keyed {k : Customer hash enc c} {boot : Nat} {s : Survivor}
    {pages : CheckpointPages Nat} (h : Reopened k boot s pages)
    (key : Core.Resolve.Retained.Slot) (mem : key ∈ k.keys) :
    ∃ x row, reopen hash enc c boot s pages = some x ∧
      (RecoveredImage.directory (Core.Resolve.Retained.project k.events)).lookup key = some row ∧
      x.receipt.lookup key = some (RecoveredImage.Compact.project k.fp row) := by
  obtain ⟨row, found, packed⟩ := k.keyed key mem
  exact ⟨k.contents, row, h.read, found, packed⟩

/-! Separating histories. -/

/-- Crash before the barrier. The staged image is not installable: the
durable media lacks the material table. Even a register that names the
root by fault reads nothing. Computed does not imply installed or readable. -/
theorem unbarriered (k : Customer hash enc c) (d : Disk) (fresh : k.Fresh d)
    (r : Register Nat) (boot : Nat) (pages : CheckpointPages Nat) :
    let s : Survivor := ⟨(Disk.crash ⟨d.durable, installed d.staged c k.names k.contents⟩), r⟩
    Computed k ∧ ¬ k.Durable s.disk ∧ ¬ Installed k s ∧
      (r.winner = some k.root.digest → pages = checkpointPages hash enc k.catalog →
        reopen hash enc c boot s pages = none) := by
  intro s
  have absent : ¬ k.Durable s.disk := by
    intro h
    have gone := fresh.2.1.symm.trans h.1
    cases gone
  refine ⟨computed k, absent, fun h => absent h.durable, fun won custody => ?_⟩
  subst custody
  rw [reopen_winner hash enc c boot (s := s) _ won, k.digest_eq]
  have read := SecondImage.Customer.unbarriered k d fresh
  rw [k.opens] at read
  exact read

/-- An earlier winner keeps the slot. A later install leaves it, so the
image is not installed and no boot reopens it. -/
theorem lost (k : Customer hash enc c) {r : Register Nat} {old : Nat}
    (won : r.winner = some old) (other : old ≠ k.root.digest) (d : Disk) (durable : k.Durable d)
    (boot : Nat) (pages : CheckpointPages Nat) :
    (install k r d durable).winner = some old ∧
    ¬ Installed k ⟨d, install k r d durable⟩ ∧
    ¬ Reopened k boot ⟨d, install k r d durable⟩ pages := by
  have kept : (install k r d durable).winner = some old :=
    (Register.race r old k.root.digest won (Ne.symm other)).2.1
  have notMine : (install k r d durable).winner ≠ some k.root.digest :=
    fun same => other (Option.some.inj (kept.symm.trans same))
  exact ⟨kept, fun h => notMine h.winner, fun h => notMine h.winner⟩

/-- A survivor whose register names another root does not reopen this
image, whatever the media hold. -/
theorem excluded (k : Customer hash enc c) {s : Survivor} {old : Nat}
    (won : s.register.winner = some old) (other : old ≠ k.root.digest) (boot : Nat)
    (pages : CheckpointPages Nat) :
    ¬ Installed k s ∧ ¬ Reopened k boot s pages :=
  ⟨fun h => other (Option.some.inj (won.symm.trans h.winner)),
    fun h => other (Option.some.inj (won.symm.trans h.winner))⟩

/-- Missing table. The register selects the image but the material object
is absent on the durable media: nothing is exposed. -/
theorem missingTable (k : Customer hash enc c) {s : Survivor}
    (won : s.register.winner = some k.root.digest) (absent : s.disk.durable k.names.material = none)
    (boot : Nat) :
    reopen hash enc c boot s (checkpointPages hash enc k.catalog) = none := by
  rw [reopen_winner hash enc c boot _ won, k.digest_eq]
  have read := k.missingRead s.disk absent
  rw [k.opens] at read
  exact read

/-- Torn write. The material object no longer hashes to the published
digest: the whole image is withheld. -/
theorem tornTable (k : Customer hash enc c) {s : Survivor}
    (won : s.register.winner = some k.root.digest) (b : Bytes)
    (held : s.disk.durable k.names.material = some b)
    (wrong : hash b ≠ hash (c.material.encode k.contents.material)) (boot : Nat) :
    reopen hash enc c boot s (checkpointPages hash enc k.catalog) = none := by
  rw [reopen_winner hash enc c boot _ won, k.digest_eq]
  have read := k.tornRead s.disk b held wrong
  rw [k.opens] at read
  exact read

/-- The writer's claim is bound to the writer's boot. Reused by a later
boot it reads nothing, even over the barriered media. Only `reopen`, which
reads the register under the current boot, serves that boot. -/
theorem reusedBoot (k : Customer hash enc c) (d : Disk) (later : Nat)
    (fresh : later ≠ k.boot) :
    checkedRead hash enc c later k.checked d = none :=
  SecondImage.staleBoot hash enc c later k.checked d (fun same => fresh same.symm)

/-! Publication at 17 and coverage at 18. -/

open RootPublication (covered_iff)

/-- The publication plan of the image root: Own's cut at 14, two table
rows, the publish section at 17 and the cover at 18. -/
def plan (k : Customer hash enc c) (epoch : Nat) (tables : List Nat) : RootPublication.Plan :=
  ⟨k.root, epoch, 14, tables, [], none⟩

theorem covered (k : Customer hash enc c) (cut : k.through = 13) (epoch : Nat)
    {tables : List Nat} (two : tables.length = 2) :
    (plan k epoch tables).publishAt = 17 ∧ (plan k epoch tables).endAt = 18 ∧
      (plan k epoch tables).closed = true := by
  have ordered : (plan k epoch tables).id.through ≤ (plan k epoch tables).start := by
    show k.root.through ≤ 14
    rw [k.identity.1, cut]
    decide
  refine ⟨?_, ?_, (covered_iff _ ordered).2 rfl⟩
  · simp [RootPublication.Plan.publishAt, plan, two]
  · simp [RootPublication.Plan.endAt, RootPublication.Plan.publishAt, plan, two]

end Customer

#print axioms read_current
#print axioms reopen_winner
#print axioms unregistered
#print axioms installs
#print axioms Installed.crash
#print axioms Installed.readable
#print axioms Installed.safe
#print axioms selected
#print axioms reopened
#print axioms Reopened.keyed
#print axioms unbarriered
#print axioms lost
#print axioms excluded
#print axioms staleWinner
#print axioms missingTable
#print axioms tornTable
#print axioms reusedBoot
#print axioms covered

end RTDB.System.Multi.WinnerReopen
