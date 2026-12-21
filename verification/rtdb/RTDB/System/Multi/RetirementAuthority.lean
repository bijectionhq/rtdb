import RTDB.Reclaim.Native
import RTDB.System.Multi.ReaderEnrollment
import RTDB.System.Multi.RetirementRead
import RTDB.System.Multi.NativeCustody
import RTDB.System.Multi.MultiCatalog

set_option autoImplicit false

namespace RTDB.System.Multi.RetirementAuthority

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Reclaim RTDB.Reclaim.Replacement
open LawfulReclamation (Eligible Authorization releasedGraph)
open PhysicalRetirement (afterRelease survivor wipe)
open SuccessorRun (through15 liveGen)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (run : ProducedSuffix.Run R) {db : Core.Incarnation}
  {s t : Reclaim.State}

/-- The two selected slots are facts about the produced records.
Only the reachability test depends on the particular graph. -/
private theorem bound_iff (graph : Reclaim.State) :
    Eligible run.input graph 11 ↔ 11 ≤ trimBound graph := by
  let x := run.input
  obtain ⟨old, _, current⟩ := PublishedSuccessor.readback x run.decoded
  obtain ⟨priorSlot, slot, _⟩ := RootPublication.guarded_pair x.old x.base.catalog
    (x.tag x.old) x.written.catalog x.earlier x.later run.decoded.early run.decoded.late
  exact ⟨fun h => h.2.2.2.2.2, fun safe => ⟨old, current, priorSlot, slot, Nat.le_refl _, safe⟩⟩

/-- No singleton-census assumption. The exclusion test runs on the input
of cancellation, including allocations and transitive dependencies. -/
theorem residual_iff (head : s.head = 15) (held : ReaderDuty.Due s 1 db 0)
    (release : Reclaim.apply s none (.release 1 .released) = .ok t) :
    Eligible run.input t 11 ↔
      ∀ p, 0 < p → p ≤ 11 → ¬ Reach s.edges (ReaderDuty.remaining s 1) (.pos p) :=
  (bound_iff run t).trans (ReaderDuty.residual held release (by rw [head]; decide))

/-- The invariant at the projected floor is both necessary and sufficient.
This statement projects a completion and does not issue a storage command. -/
theorem floor_iff (head : s.head = 15) (held : ReaderDuty.Due s 1 db 0)
    (release : Reclaim.apply s none (.release 1 .released) = .ok t) :
    Eligible run.input t 11 ↔ ({ t with floor := 11 } : Reclaim.State).inv := by
  have same := (ReaderDuty.cancel held release).2.2.2.1
  have legal := (apply_sound release).1
  rw [bound_iff run t, trim_bound_iff (s := t) (through := 11) (by rw [same, head]; decide)]
  exact ⟨fun safe => ⟨legal.1, safe, legal.2.2⟩, fun h => h.2.1⟩

theorem competing {i first : Nat} {root : Root} (head : s.head = 15)
    (held : ReaderDuty.Due s 1 db 0)
    (release : Reclaim.apply s none (.release 1 .released) = .ok t)
    (other : i ≠ 1) (live : s.live i root) (start : root.target.suffix = some first)
    (positive : 0 < first) (early : first ≤ 11) : ¬ Eligible run.input t 11 := by
  intro allowed
  exact (residual_iff run head held release).mp allowed first positive early
    (.seed (.inr (.inr ⟨i, root, other, live, .inr (.inr
      ⟨first, first, start, rfl, Nat.le_refl _, by rw [head]; exact early.trans (by decide)⟩)⟩)))

theorem inflight {p : Nat} {obj : Core.ObjectName} (head : s.head = 15) (held : ReaderDuty.Due s 1 db 0)
    (release : Reclaim.apply s none (.release 1 .released) = .ok t)
    (allocated : s.inflight (.obj obj)) (depends : s.edges (.obj obj) (.pos p))
    (positive : 0 < p) (early : p ≤ 11) :
    ¬ Eligible run.input t 11 := by
  intro allowed
  exact (residual_iff run head held release).mp allowed p positive early
    (.edge (.seed (.inr (.inl allocated))) depends)

theorem selected (db : Core.Incarnation) :
    Authorization run db (LiveProtection.census db) :=
  ReaderEnrollment.enrolled run db

theorem eligible (db : Core.Incarnation) : Eligible run.input (releasedGraph db) 11 :=
  (selected run db).eligible

/-- Fix the replay graph to the serving incarnation at the final edit.
The numeric catalog namespace still needs its external interpretation. -/
theorem «scoped» :
    run.gates.delivery.seat 15 run.gates.db = some (⟨0, 2⟩, 2) ∧
    Authorization run run.gates.db (LiveProtection.census run.gates.db) ∧
    Eligible run.input (releasedGraph run.gates.db) 11 :=
  ⟨run.gates.delivery.occupied 6 (by decide), selected run _, eligible run _⟩

/-- An early second session still owns position one after cancellation.
A delayed request with that same identity and cut misses the floor.
Installing another writer in the interval fences epoch two but cannot
erase the second session or increase its trim bound. -/
theorem interleaving (db other : Core.Incarnation) :
    Eligible run.input (releasedGraph db) 11 ∧
    Reclaim.apply (afterRelease db) none (.retain (.session other) 3 (replayTarget 0)) =
      .error .belowFloor ∧
    ∃ both after,
      Reclaim.apply (LiveProtection.census db) none
        (.retain (.session other) 3 (replayTarget 0)) = .ok both ∧
      Reclaim.apply both none (.release 1 .released) = .ok after ∧
      Reclaim.apply after none (.install 3) = .ok (ReaderDuty.seat after 3) ∧
      (∀ names, Reclaim.apply (ReaderDuty.seat after 3) (some 2) (.grant names) =
        .error .notInstalled) ∧
      ReaderDuty.Due (ReaderDuty.seat after 3) 3 other 0 ∧
      ¬ Eligible run.input (ReaderDuty.seat after 3) 11 := by
  let both := ReaderEnrollment.together db other 0
  let after := ReaderEnrollment.remaining db other 0
  obtain ⟨enter, leave, _, due⟩ := ReaderEnrollment.overlap db other 0
  have epoch : after.epoch = some 2 := rfl
  have first : ReaderDuty.Due both 1 db 0 := ⟨rfl, rfl, rfl⟩
  have second : ReaderDuty.Due both 3 other 0 := ⟨rfl, rfl, rfl⟩
  have blocked := competing run (s := both) (first := 1)
    (root := ⟨.session other, replayTarget 0⟩) rfl first leave
    (by decide : (3 : Nat) ≠ 1) second rfl (by decide) (by decide)
  obtain ⟨install, fenced, kept, bound⟩ :=
    ReaderDuty.install (next := 3) (apply_sound leave).1 epoch (by decide)
  refine ⟨eligible run db, stale_reacquire (s := afterRelease db) (after := 0)
    (show 0 < 11 by decide) other 3 rfl rfl rfl, both, after, enter, leave,
    install, fenced, (kept 3 _).mpr due, ?_⟩
  intro allowed
  exact blocked ((bound_iff run after).mpr
    (Nat.le_trans ((bound_iff run _).mp allowed) bound.le))

/-- The selected graph discharges both tests without a supplied ledger
equality. The floor is still zero at the end of cancellation. -/
theorem projection (db : Core.Incarnation) :
    Eligible run.input (releasedGraph db) 11 ∧
    (releasedGraph db).floor = 0 ∧ (afterRelease db).floor = 11 ∧
    (afterRelease db).inv ∧
    (∀ p, 0 < p → p ≤ 11 →
      ¬ Reach (LiveProtection.census db).edges
        (ReaderDuty.remaining (LiveProtection.census db) 1) (.pos p)) ∧
    (afterRelease db).reach (.obj ⟨db, 11⟩) ∧
    ∀ p, 0 < p → p ≤ 15 → ((afterRelease db).reach (.pos p) ↔ 11 < p) := by
  have auth := selected run db
  have head : (LiveProtection.census db).head = 15 := by rw [auth.observed] <;> rfl
  obtain ⟨_, _, _, floor, obj, tail, _⟩ := LawfulReclamation.floor_projection auth.permission
  exact ⟨auth.eligible, rfl, floor, (floor_iff run head auth.held auth.release).mp auth.eligible,
    (residual_iff run head auth.held auth.release).mp auth.eligible, obj, tail⟩

/-- The selected replay cancellation leaves the native registration
covering zero. Even closing its independently indexed local slot and
draining once can leave a second operation outstanding. Slot zero is
the local index for a singleton observation stream, not a root ID. -/
theorem cessation_gap :
    let db := run.gates.db
    let events : List Reclaim.Native.LocalEdit :=
      [.admitSlot, .beginIO, .beginIO, .close, .drain]
    let localRun := fun edits : List Reclaim.Native.LocalEdit =>
      Reclaim.Exec.Observations.replay (edits.map (Reclaim.Native.LocalEdit.event 0))
    Compose.Ledger.Next (some ⟨6, LiveProtection.census db⟩)
      (.update 6 none (.release 1 .released)) (some ⟨7, releasedGraph db⟩) ∧
    ¬ ReaderDuty.Due (releasedGraph db) 1 db 0 ∧
    Eligible run.input (releasedGraph db) 11 ∧
    Reclaim.apply (afterRelease db) none (.retain (.session db) 3 (replayTarget 0)) =
      .error .belowFloor ∧
    (LiveProtection.current db).sessions = [(db, .active ⟨2, [⟨0, none⟩]⟩)] ∧
    localRun events = some { slots := [⟨0, 1, true⟩], usedSlots := [0] } ∧
    localRun (events ++ [.drop]) = none ∧
    localRun (events ++ [.drain, .drop]) = some { usedSlots := [0] } ∧
    localRun (events ++ [.drain, .drop, .admitSlot]) = none := by
  intro db events localRun
  obtain ⟨cancel, gone, active⟩ := LiveProtection.active_after_release db
  exact ⟨cancel, gone, eligible run db, (interleaving run db db).2.1, active,
    rfl, rfl, rfl, rfl⟩

/-- In the ordinary L0 branch even an already decoded pair needs direct
access to the old file. This tree is separate from the packed run. -/
theorem l0_access {D P : Type} (database old tail : Nat)
    (access : Repr.Catalog.Cold.Storage)
    (reader : RecoveredImage.Header D → Option (CheckpointMaterial.Tree × List P))
    (header : RecoveredImage.Header D) (payload : List P)
    (read : reader header = some (MultiCatalog.tree database old tail, payload)) :
    let base := CheckpointMaterial.predecessor old
    let fresh := TableCommit.tailFile tail
    RootOpening.directRead access database reader header =
      some (MultiCatalog.tree database old tail, payload) ↔
      Repr.Catalog.Cold.follow access database 0 base = .opened base ∧
      Repr.Catalog.Cold.follow access database 0 fresh = .opened fresh := by
  intro base fresh
  by_cases a : Repr.Catalog.Cold.follow access database 0 (CheckpointMaterial.predecessor old) =
      .opened (CheckpointMaterial.predecessor old) <;>
    by_cases b : Repr.Catalog.Cold.follow access database 0 (TableCommit.tailFile tail) =
      .opened (TableCommit.tailFile tail) <;>
    simp [RootOpening.directRead, read, MultiCatalog.required_eq, base, fresh, a, b]

variable [DecidableEq R]
  {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
  {policy : RootPolicy Nat (List R)} {noRoot : List R}

/-- The application floor and the survivor's member bases are different
coordinates. The same voter serves the entire protected suffix after
one named loss. Neither a full sweep nor archive dispatch follows. -/
theorem completed
    (received : Transfer disk policy run.input.digest noRoot run.input.candidate run.input.object)
    (k : Nat) (member : k ∈ liveGen.members) :
    let x := run.input
    let db := run.gates.db
    run.gates.delivery.seat 15 db = some (⟨0, 2⟩, 2) ∧
    Reclaim.apply (LiveProtection.census db) none (.release 1 .released) =
      .ok (releasedGraph db) ∧
    (afterRelease db).floor = 11 ∧
    Steps HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (wipe x k) ∧
    (survivor x).keys 1 = .deleted ∧ (survivor x).dropped 1 = true ∧
    (∀ p, 7 ≤ p → p ≤ 11 → ¬ (afterRelease db).reach (.pos p) ∧
      ¬ MemberHolds (survivor x) 1 2 p ∧ MemberHolds (survivor x) 2 2 p ∧
      SegmentOpenable (survivor x) 2 p) ∧
    CheckpointCovers HistoryA.hash [] (wipe x k) 11 ∧
    (SegmentOpenable (wipe x k) 2 11 ↔ k ≠ 2) ∧
    ∃ j ∈ liveGen.members, ∀ p, 12 ≤ p → p ≤ 15 →
      (afterRelease db).reach (.pos p) ∧ MemberHolds (wipe x k) j 2 p ∧
        SegmentOpenable (wipe x k) 2 p := by
  intro x db
  obtain ⟨seat, auth, _⟩ := «scoped» run
  obtain ⟨_, _, floor, _, _, _, reached⟩ := projection run db
  obtain ⟨_, deleted, dropped, _, copies, _⟩ := PhysicalRetirement.material x
  obtain ⟨loss, cover, direct, j, voter, tail⟩ :=
    PhysicalRetirement.one_loss x auth.permission.handoff received k member
  refine ⟨seat, auth.release, floor, (PhysicalRetirement.authorized_path auth received).tail loss,
    deleted, dropped, ?_, cover, direct, j, voter, ?_⟩
  · intro p lo hi
    have interval := reached p (Nat.lt_of_lt_of_le (by decide : 0 < 7) lo)
      (hi.trans (by decide : 11 ≤ 15))
    exact ⟨fun h => Nat.not_lt_of_ge hi (interval.mp h), copies p lo hi⟩
  · intro p lo hi
    exact ⟨(reached p (Nat.lt_of_lt_of_le (by decide : 0 < 12) lo) hi).mpr lo, tail p lo hi⟩

/-- Even with trim authority and a transfer, a different full catalog
cannot yield a direct opening at the completed floor. -/
theorem stale_root {P : Type} (db : Core.Incarnation)
    (received : Transfer disk policy run.input.digest noRoot run.input.candidate run.input.object)
    (rival : List R) (collision : run.input.project rival = run.input.project run.input.written.catalog)
    (distinct : rival ≠ run.input.written.catalog)
    (access : Repr.Catalog.Cold.Storage) (decode : Repr.Catalog.Pages.Bytes → Option P)
    (pages : Repr.Catalog.Pages.CheckpointPages Nat) (files : Nat → Option Repr.Catalog.Pages.Bytes) :
    let x := run.input
    Eligible x (releasedGraph db) 11 ∧
    ∀ result, ¬ Opens disk policy x.digest noRoot x.candidate
      (RootOpening.directRead access x.db (RootOpening.fromRegister x.project x.hash x.enc
        decode x.db 11 x.base.mask (afterRelease db).floor (some rival) (some pages) files)) result :=
  ⟨eligible run db, NativeCustody.catalog_conflict received run.input.project rival collision
    distinct access run.input.hash run.input.enc decode run.input.db 11 run.input.base.mask
    (afterRelease db).floor pages files⟩

end
end RTDB.System.Multi.RetirementAuthority
