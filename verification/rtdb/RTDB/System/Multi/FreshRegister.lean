import RTDB.System.Multi.FreshFlush

set_option autoImplicit false

namespace RTDB.System.Multi.FreshRegister

open _root_.Logkeeper.Composition (RootRef)
open _root_.Logkeeper.Ideal (BatchSeal history)
open _root_.Logkeeper.RegisterObservation (Scope observe exact_read)
open RecoveredImage
open NativePublication (Tagged cas write)
open RootPublication (Plan)
open RegisteredPublication.Installation (checks accepted view)
open FreshFlush (plan positions)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 2000000

variable {A D R : Type}

/-- Local recording of the epoch-three hot projection of the replayed basis.
One changed edit counts as one generation here, independently of HeadAnnex
and placement revisions. Availability and authority at twenty are external. -/
def prior (old : D) : Tagged D :=
  write (RegisteredPublication.Installation.prior D) 3 (.hot [0, 6, 20] (.covered (20, old)) none)

theorem current (old : D) : (prior old).value.epoch ≤ 3 := Nat.le_refl 3
theorem free (old : D) : ((prior old).value.roots 24).winner = none := rfl

theorem predecessor (r : ProducedSuffix.L0 R) (codec : Repr.Catalog.Pages.Codec FrozenClock.Clock)
    (mark : Nat) :
    let old := (MultiRoot.Advance.header20 r codec mark).catalog
    cas (RegisteredPublication.Installation.prior (List R)) 0 3
      (.hot [0, 6, 20] (.covered (20, old)) none) = (.applied, prior old) ∧
    (prior old).value.roots 20 = MultiRoot.Advance.register20 r codec mark ∧
    ((prior old).value.roots 24).winner = none :=
  ⟨rfl, rfl, rfl⟩

def media (s : Store A D) (db digest : Nat) (im : Image A) (old : D) : Store A D :=
  view s db ((plan digest).finish (s.digest (writePages im)) (prior old) checks)

theorem sample (s : Store A D) (db digest : Nat) (im : Image A) (old : D) :
    (media s db digest im old).register db 24 =
      ((plan digest).finish (s.digest (writePages im)) (prior old) checks).value.roots 24 := by
  simp only [media, view, ↓reduceIte]

theorem binding {s : Store A D} (db digest : Nat) (im : Image A) (old : D) (b : Binding s) :
    Binding (media s db digest im old) := ⟨b.header, b.catalog⟩

private def readThrough {s : Store A D} {r : RootRef Nat D} (db : Nat) (book : Tagged D)
    (read : Opened s r) : Opened (view s db book) r :=
  ⟨read.fetched, read.evidence, read.maskingBase, read.stored, read.loss, read.found,
    read.checkedBasis, read.raised, read.sealedRaise, read.pages, read.available,
    read.checked, read.canonical, read.decoded⟩

def opened {s : Store A D} {r : RootRef Nat D} (db digest : Nat) (im : Image A) (old : D)
    (read : Opened s r) : Opened (media s db digest im old) r :=
  readThrough db ((plan digest).finish (s.digest (writePages im)) (prior old) checks) read

variable (s : Store A D) (db digest : Nat) (im : Image A) (old : D)

theorem won :
    ((media s db digest im old).register db 24).winner = some (s.digest (writePages im)) := by
  simp only [sample, Plan.finish, accepted, ↓reduceIte]
  exact RootPublication.winner (p := plan digest) (current old) (free old) rfl (by decide : 24 ≤ 25)

/-- The first send protects the new catalog after the table group.
The second is reconciliation after cover, independent of reply delivery. -/
theorem installed :
    let d := s.digest (writePages im)
    let stage := (plan digest).pending d (prior old)
    let book := (plan digest).finish d (prior old) checks
    cas (prior old) 1 3 (.hot [0, 6, 24] .absent (some (24, d))) = (.applied, stage) ∧
    (stage.value.roots 24).protects d ∧ (stage.value.roots 24).winner = none ∧
    cas stage 2 3 (.hot [0, 6, 24] (.covered (24, d)) none) = (.applied, book) ∧
    book.tag = 3 ∧ (media s db digest im old).register db 24 = book.value.roots 24 ∧
    ((media s db digest im old).register db 24).winner = some d := by
  intro d stage book
  have held := RootPublication.staged (p := plan digest) (catalog := d) (current old)
  refine ⟨rfl, held.1, held.2.trans (free old), ?_, ?_, sample s db digest im old,
    won s db digest im old⟩ <;>
    simp only [book, Plan.finish, accepted, ite_true, Plan.registered, (positions digest).1] <;> rfl

/-- An interrupted checkpoint put, an uploaded object awaiting append and
a covered log awaiting projection can all still have the staged register. -/
theorem «partial» :
    let d := s.digest (writePages im)
    let stage := (plan digest).pending d (prior old)
    (stage.value.roots 24).protects d ∧ (stage.value.roots 24).winner = none ∧
    (media s db digest im old).register db 24 ≠ stage.value.roots 24 := by
  intro d stage
  obtain ⟨_, held, vacant, _⟩ := installed s db digest im old
  refine ⟨held, vacant, fun eq => ?_⟩
  have selected := won s db digest im old
  rw [eq, vacant] at selected
  cases selected

/-- The checkpoint PUT changes lookup independently of the pending register.
Even a completed PUT can be stranded by the writer's final ledger refresh.
The witness of physical completion comes from the receiver. -/
theorem interrupted {r : RootRef Nat D} (read : Opened s r)
    (database : r.db = db) (cut : r.through = 24) (same : read.pages = writePages im)
    (mark : List (Nat × Nat)) (changed : checks.planned ≠ mark) :
    let d := s.digest (writePages im)
    let stage := (plan digest).pending d (prior old)
    let uploaded := view s db stage
    let stopped := { uploaded with lookup := fun _ => none }
    let orphan := (plan digest).finish d (prior old) { checks with refreshed := mark }
    stopped.register = uploaded.register ∧ ¬ Nonempty (Opened stopped r) ∧
    Nonempty (Opened uploaded r) ∧ orphan = stage ∧
    (uploaded.register db 24).winner = none ∧
    Nonempty (Opened (media s db digest im old) r) ∧
    ((media s db digest im old).register r.db r.through).winner = some read.fetched.bytes.catalog := by
  intro d stage uploaded stopped orphan
  refine ⟨rfl, ?_, ⟨readThrough db stage read⟩, ?_, ?_,
    ⟨opened db digest im old read⟩, ?_⟩
  · rintro ⟨bad⟩
    have impossible : none = some (Returned.mk bad.fetched bad.stored bad.loss) := bad.found
    cases impossible
  · exact FreshFlush.overtaken digest { checks with refreshed := mark } changed d (prior old)
      (by decide : checks.canStage = true)
  · simp only [uploaded, view, ↓reduceIte]
    exact (RootPublication.staged (p := plan digest) (catalog := d) (current old)).2.trans (free old)
  · rw [database, cut, ← read.checked, same]
    exact won s db digest im old

/-- A changed generation with the same epoch can still be retried.
The second pending upload survives recomputation at the required cut. -/
theorem retryVacant (d other : D) (distinct : other ≠ d) :
    let stage := (plan digest).pending d (prior old)
    let held := write stage 3 (.hot [0, 6, 24] .absent (some (24, other)))
    let promote := NativePublication.Edit.hot [0, 6, 24] (.covered (24, d)) none
    let next := write held 3 promote
    cas held stage.tag 3 promote = (.conflict, held) ∧
    (held.value.roots 24).winner = none ∧
    cas held held.tag 3 promote = (.applied, next) ∧ next.tag = 4 ∧
    (next.value.roots 24).winner = some d ∧
    (next.value.roots 24).winner ≠ some other ∧ (next.value.roots 24).protects other := by
  intro stage held promote next
  refine ⟨rfl, rfl, rfl, rfl, rfl, fun eq => distinct (Option.some.inj eq.symm), Or.inr (Or.inl ?_)⟩
  change other ∈ [d, other, d]
  simp

/-- A competitor or a successor can advance the very same tag.
Refetch distinguishes a retained incumbent from an epoch fence.
Recompute the selection only: Rust elides the PUT on an unchanged register. -/
theorem retry (d rival : D) (different : rival ≠ d) :
    let stage := (plan digest).pending d (prior old)
    let promote := NativePublication.Edit.hot [0, 6, 24] (.covered (24, d)) none
    let race := write stage 3 (.hot [0, 6, 24] (.covered (24, rival)) none)
    let takeover := write stage 4 (.hot [0, 6, 24] .absent none)
    let retry := race.value.edit 3 promote
    cas race stage.tag 3 promote = (.conflict, race) ∧
    (retry.roots 24).protects d ∧ (retry.roots 24).winner = some rival ∧
    (retry.roots 24).winner ≠ some d ∧
    cas takeover stage.tag 3 promote = (.conflict, takeover) ∧
    cas takeover takeover.tag 3 promote = (.fenced, takeover) := by
  intro stage promote race takeover retry
  refine ⟨rfl, Or.inr (Or.inl ?_), rfl, fun eq => different (Option.some.inj eq), rfl, rfl⟩
  change d ∈ [d, rival, d]
  simp

private theorem report_pool (s : ThirdTenure.Keeper R) (S n : Nat) (r : R) (v : Nat → Bool) :
    (_root_.Logkeeper.ControlPackets.report s S n r v).pool = s.pool := rfl
private theorem report_ver (s : ThirdTenure.Keeper R) (S n : Nat) (r : R) (v : Nat → Bool) :
    (_root_.Logkeeper.ControlPackets.report s S n r v).ver = s.ver := rfl

/-- Scope equality checks the pool, segment, head version, writer epoch,
register generation and cut together. The resolver is still physical input. -/
theorem observed [DecidableEq R] {t : ThirdTenure.Keeper R}
    (ready : ThirdTenure.Synchronized t 22 24) (codec : ProducedSuffix.Codec R)
    (data : R) (batch : BatchSeal (List R)) (left right : Repr.Catalog.Publication)
    (actual : Scope Nat) (tag : List R → Nat)
    (store : Store A (List R)) (previous : List R) (ref : RootRef Nat (List R))
    (database : ref.db = db) (cut : ref.through = 24)
    (resolve : List R → Option (RootRef Nat (List R))) :
    let d := store.digest (writePages im)
    let digest := tag d
    let book := (plan digest).finish d (prior previous) checks
    let id := (plan digest).id
    let own := codec.putCut 25 data 64 batch
    let a := codec.putTable 26 own 0 left
    let b := codec.putTable 27 a 3 right
    let pub := codec.putSection 28 b (.publish id 64)
    let cover := codec.putSection 29 pub (.cover id 28)
    let o := FreshFlush.owner codec data batch left right digest
    let u := FreshFlush.tip29 t own a b pub cover
    let expected : Scope Nat := ⟨db, u.pool, 3, u.ver, book.value.epoch, book.tag, book.value.latest⟩
    u.head = .hot 3 ∧ codec.read o (history u 25) = some (.cut (64, batch)) ∧
    (plan digest).readback 64 d (prior previous) checks (history u)
      (FreshFlush.tableOf codec o) (FreshFlush.sectionOf codec o) 26 28 29 =
      some ((media store db digest im previous).register db 24) ∧
    (observe expected actual ((media store db digest im previous).register db 24).winner
      (fun _ => resolve) ref = some ref ↔
      actual = ⟨db, t.pool, 3, t.ver, 3, 3, 24⟩ ∧ resolve d = some ref) := by
  intro d digest book id own a b pub cover o u expected
  obtain ⟨_, _, _, _, _, hot, h25, h26, h27, h28, h29⟩ :=
    FreshFlush.packets ready own a b pub cover
  obtain ⟨cutRow, first, second, published, covered⟩ :=
    FreshFlush.decoded codec data batch left right digest
  refine ⟨hot, (congrArg (codec.read o) h25).trans cutRow, ?_, ?_⟩
  · have files : [26, 27].mapM (fun n => FreshFlush.tableOf codec o (history u n)) =
        some [0, 3] := by
      have ha : FreshFlush.tableOf codec o (history u 26) = some 0 :=
        (congrArg (FreshFlush.tableOf codec o) h26).trans first
      have hb : FreshFlush.tableOf codec o (history u 27) = some 3 :=
        (congrArg (FreshFlush.tableOf codec o) h27).trans second
      simp [List.mapM_cons, ha, hb]
    rw [sample]
    exact (plan digest).readback_exact 64 d (prior previous) checks (history u)
      (FreshFlush.tableOf codec o) (FreshFlush.sectionOf codec o) files
      ((congrArg (FreshFlush.sectionOf codec o) h28).trans published)
      ((congrArg (FreshFlush.sectionOf codec o) h29).trans covered)
  have uPool : u.pool = t.pool := by
    simp only [u, FreshFlush.tip29, RegisteredPublication.afterTables, report_pool]
  have uVer : u.ver = t.ver := by
    simp only [u, FreshFlush.tip29, RegisteredPublication.afterTables, report_ver]
  have shape : expected = ⟨db, t.pool, 3, t.ver, 3, 3, 24⟩ := by
    dsimp only [expected]
    rw [uPool, uVer]
    simp only [book, Plan.finish, accepted, ite_true, Plan.registered,
      (positions digest).1] <;> rfl
  rw [shape, exact_read, won]
  constructor
  · rintro ⟨same, _, _, found⟩
    exact ⟨same, found⟩
  · rintro ⟨same, found⟩
    subst actual
    exact ⟨rfl, database, cut, found⟩

/-- Keep the complete checkpoint lookup, header validity, decoder and
winner unchanged. Losing just the pages precludes every opening. -/
theorem missingPages (r : RootRef Nat D) :
    let full := media s db digest im old
    let lost := { full with pages := fun _ => none }
    lost.lookup = full.lookup ∧ lost.register = full.register ∧
    (lost.register db 24).winner = some (s.digest (writePages im)) ∧
    ¬ Nonempty (Opened lost r) := by
  intro full lost
  refine ⟨rfl, rfl, won s db digest im old, ?_⟩
  rintro ⟨read⟩
  have impossible : none = some read.pages := read.available
  cases impossible

end
end RTDB.System.Multi.FreshRegister
