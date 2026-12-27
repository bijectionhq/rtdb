import Logkeeper.InterruptedRecovery
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.RetirementA
import RTDB.System.Multi.SuccessorRun

set_option autoImplicit false

namespace RTDB.System.Multi.InterruptedPublication

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootPolicy RootRef RootWitness Transfer delivered_iff lookup receiveMany syncWrites synced_value)
open _root_.Logkeeper.Ideal
open RootPublication RetirementA

noncomputable section

/-- Prefixes of the same one-table recording as RootPublication.two_cuts.
The stored replay root changes *before* coverage and the register write.
Keep the actual cut still owed to the pending flush, including across B. -/
theorem replay_cuts :
    let old : Schedule.Stamp := ⟨6, 6, 220⟩
    let next : Schedule.Stamp := ⟨7, 8, 222⟩
    let opening : Schedule.RS := ⟨6, old, 0, 0, none, none, true, true⟩
    let first : Schedule.Root := ⟨6, 0, old, 0⟩
    let second : Schedule.Root := ⟨11, 0, next, 0⟩
    let log : List Schedule.Entry :=
      [.boundary, .tx (.at .terminal 222), .file .material, .publish first, .beacon,
       .cut, .file .material, .publish second, .beacon]
    let boot := fun n => (Schedule.replay Schedule.verify opening (log.take n)).map fun rs =>
      (rs.lsn, rs.stamp, rs.cut.map (·.through), rs.stored.map (·.through))
    boot 1 = some (7, old, some 6, none) ∧
    boot 2 = some (8, next, some 6, none) ∧
    boot 3 = some (9, next, some 6, none) ∧
    boot 4 = some (10, next, none, some 6) ∧
    boot 5 = some (11, next, none, some 6) ∧
    boot 6 = some (12, next, some 11, some 6) ∧
    boot 7 = some (13, next, some 11, some 6) ∧
    boot 8 = some (14, next, none, some 11) ∧
    boot 9 = some (15, next, none, some 11) := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

variable {C Db D V : Type} [DecidableEq Db] [DecidableEq D]

/-- X-2 supplies the current tagged inventory. X-8 supplies the durable
object. Resolve its catalog in the scoped decoder, never by coercing a
page digest into a checkpoint reference. A fresh receiver can lack the
object even when the last CAS took effect and lost its reply. -/
theorem registered_transfer {p : Plan} {catalog : C} {prior : NativePublication.Tagged C}
    (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots p.id.through).winner = none)
    (ordered : p.id.through ≤ p.start)
    (resolve : C → Option (RootRef Db D))
    {candidate : RootWitness Db D} {obj : Object Db D V}
    (atCut : candidate.ref.through = p.id.through)
    (names : resolve catalog = some candidate.ref)
    (store : RootRef Db D → Option (Object Db D V))
    (earlier later pending : List (RootRef Db D × Object Db D V))
    (kept : ∀ e ∈ later, e.1 ≠ candidate.ref)
    {policy : RootPolicy Db D} {hash : V → D} {noRoot : D}
    (checked : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch)
    (keys : List (RootRef Db D)) :
    let writes := earlier ++ [(candidate.ref, obj)] ++ later
    let durable := syncWrites store (writes ++ pending) writes.length
    let boot := fun (book : NativePublication.Tagged C) =>
      Transfer (((book.value.roots candidate.ref.through).winner.bind resolve),
        receiveMany durable keys) policy hash noRoot candidate obj
    ¬ boot prior ∧ ¬ boot (p.pending catalog prior) ∧
    (boot (p.registered catalog prior) ↔ p.unrooted = none ∧ candidate.ref ∈ keys) := by
  intro writes durable boot
  have held : durable candidate.ref = some obj :=
    synced_value store candidate.ref obj earlier later pending kept
  have rule (book : NativePublication.Tagged C) :
      boot book ↔ (book.value.roots p.id.through).winner.bind resolve = some candidate.ref ∧
        candidate.ref ∈ keys := by
    unfold boot
    rw [delivered_iff _ _ _ held checked, atCut]
  rw [rule prior, rule (p.pending catalog prior), rule (p.registered catalog prior),
    (staged (catalog := catalog) fresh).2, projection fresh, free]
  by_cases ready : p.unrooted = none
  · simp [(covered_iff p ordered).2 ready, names, ready]
  · simp [mt (covered_iff p ordered).1 ready, ready]

/-- LK-16 at the *predecessor* end. The later winner through eleven
cannot substitute for the sealed reference at six. Build the actual gate
from the two-edit inventory and the independent non-register obligations.
Pending key retirement stops the sweep even with both winners present. -/
theorem boundary_retirement {R : Type} (a b : Nat) (old current : C)
    (issued : Issued R) (state : Sys Nat Nat R Nat) (seg : TailSegment)
    (genesis : Genesis Nat Nat) (succId : Nat) (cp : Checkpoint (NativeHistory.Digest R) R)
    (floor lease : Nat) (manifest : List (PublishedPack R))
    (hot : state.head = .hot succId) (distinct : succId ≠ seg.id)
    (installed : ∃ g t, state.gen succId = some g ∧ state.installed succId = some t ∧
      g.base = seg.«end» + 1)
    (fenced : ∃ sr, state.sealed seg.id = some sr ∧ sr.E = seg.«end»)
    (evidence : cp.evidence = .sealed seg.id) (atSix : cp.through = 6)
    (last : seg.«end» = 6) (verified : cp.Verified NativeHistory.link NativeHistory.seed state)
    (readers : seg.«end» ≤ floor) (key : ∃ k, state.keys seg.id = .live k)
    (packs : ManifestCovers issued state genesis seg manifest) :
    let prior : NativePublication.Tagged C := ⟨0, NativePublication.empty C⟩
    let gate := fun (book : NativePublication.Tagged C) =>
      LiveDropGate issued old state seg genesis succId cp book.value.roots floor false manifest
    let stagedBook := (boundary a).pending old prior
    let finalBook := pair a b old current
    let sweep := fun book ack => dropTail cp.through floor
      (fun _ => (journalledDisposition (gate book) .absent ack).1) [seg]
    ¬ gate stagedBook ∧ gate finalBook ∧
    sweep stagedBook (.retired lease) = [] ∧ sweep finalBook .pending = [] ∧
    sweep finalBook (.retired lease) = [seg.id] := by
  intro prior gate stagedBook finalBook sweep
  have blocked : ¬ gate stagedBook := by
    intro admitted
    have won := admitted.promoted
    rw [atSix] at won
    change (none : Option C) = some old at won
    contradiction
  have exactEnd := atSix.trans last.symm
  have admitted : gate finalBook := by
    refine ⟨hot, distinct, installed, fenced, evidence, exactEnd, verified, ?_,
      readers, rfl, key, packs⟩
    rw [atSix]
    exact (both_slots a b old current).1
  have bound : seg.«end» ≤ min cp.through floor := by omega
  refine ⟨blocked, admitted, ?_, ?_, ?_⟩ <;>
    simp [sweep, dropTail, bound, journalledDisposition, blocked, admitted, beginLedger, settleLedger]

open SuccessorRun (through11 through15 attested11 liveGen)

set_option maxRecDepth 8192 in
set_option maxHeartbeats 8000000 in
/-- Same committed continuation through 15 on either side of the
register effect. Once delivery succeeds, specialize the current proof
at 11 to an ideal trim of voter 1. Voter 2 still has its original floor.
This is provider admission only. Reader, archive and application release
obligations are independent, as is native interpretation of the suffix. -/
theorem single_boot {R : Type} [DecidableEq R]
    (row : Nat → R) (claim data : R) (suffix : Nat → R)
    (a b : Nat) (old current : C) (resolve : C → Option (RootRef Db (List R)))
    {candidate : RootWitness Db (List R)} {obj : Object Db (List R) V}
    (checks : Checks) (accepted : checks.accepts = true)
    (table : R → Option Nat) (decode : R → Option NativePublication.Positioned.Section)
    (file : table (suffix 13) = some 1)
    (published : decode (suffix 14) = some (.publish (single b).id 51))
    (covered : decode (suffix 15) = some (.cover (single b).id 14))
    (cut : candidate.ref.through = 11)
    (chain : candidate.ref.chain = (attested11 row claim data suffix).chain)
    (basis : candidate.evidence = .committed 2 (attested11 row claim data suffix))
    (names : resolve current = some candidate.ref)
    (store : RootRef Db (List R) → Option (Object Db (List R) V))
    (pending : List (RootRef Db (List R) × Object Db (List R) V))
    {policy : RootPolicy Db (List R)} {hash : V → List R} {noRoot : List R}
    (checked : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch)
    (keys : List (RootRef Db (List R))) :
    let prior := (boundary a).registered old ⟨0, NativePublication.empty C⟩
    let durable := syncWrites store ([(candidate.ref, obj)] ++ pending) 1
    let disk := fun (book : NativePublication.Tagged C) =>
      ((book.value.roots candidate.ref.through).winner.bind resolve, receiveMany durable keys)
    let selected := disk (pair a b old current)
    let t := through15 row claim data suffix
    (single b).readback 51 current prior checks (history t) table decode 13 14 15 =
      some ((pair a b old current).value.roots 11) ∧
    ¬ Transfer (disk ((single b).pending current prior)) policy hash noRoot candidate obj ∧
    (Transfer selected policy hash noRoot candidate obj ↔ candidate.ref ∈ keys) ∧
    (candidate.ref ∈ keys →
      lookup selected candidate.ref = some obj.fetch ∧
      (Checkpoint.mk candidate.ref.through candidate.ref.chain
        (history (through11 row claim data suffix)) candidate.evidence).Verified HistoryA.hash [] t ∧
      ∃ u, Step HistoryA.hash [] t u ∧ u.trimBase 1 2 = 12 ∧ u.trimBase 2 2 = 7 ∧
        u.acc 1 2 = 15 ∧ u.acc 2 2 = 15 ∧
        (∀ n, 7 ≤ n → n ≤ 11 → ¬ MemberHolds u 1 2 n ∧ SegmentOpenable u 2 n) ∧
        (∀ n, 12 ≤ n → n ≤ 15 → MemberHolds u 1 2 n ∧ MemberHolds u 2 2 n)) := by
  intro prior durable disk selected t
  have closed : (boundary a).closed = true :=
    (covered_iff (boundary a) (by decide : 6 ≤ 8)).2 rfl
  have fresh : prior.value.epoch ≤ (single b).epoch := by
    unfold prior Plan.registered
    rw [closed] <;> exact Nat.le_refl 2
  have free : (prior.value.roots (single b).id.through).winner = none := by
    unfold prior Plan.registered
    rw [closed] <;> rfl
  have readback : (single b).readback 51 current prior checks (history t) table decode 13 14 15 =
      some ((pair a b old current).value.roots 11) := by
    have files : (List.range' 13 (single b).tables.length).mapM
        (fun n => table (history t n)) = some (single b).tables := by
      change [13].mapM (fun n => table (history t n)) = some [1]
      have one : table (history t 13) = some 1 := file
      simp [List.mapM_cons, one]
    have pub : decode (history t 14) = some (.publish (single b).id 51) := published
    have cover : decode (history t 15) = some (.cover (single b).id (single b).publishAt) := covered
    simp only [Plan.readback, files, pub, cover, and_self, ite_true, Plan.finish, accepted]
    rfl
  have cuts := registered_transfer (p := single b) (catalog := current) (obj := obj)
    (candidate := candidate) fresh free
    (by decide : 11 ≤ 12) resolve cut names store [] [] pending (by simp) checked keys
  have available : Transfer selected policy hash noRoot candidate obj ↔ candidate.ref ∈ keys :=
    ⟨fun h => (cuts.2.2.mp h).2, fun delivered => cuts.2.2.mpr ⟨rfl, delivered⟩⟩
  refine ⟨readback, cuts.2.1, available, ?_⟩
  intro delivered
  have installed : candidate.evidence.Installed HistoryA.hash []
      (through11 row claim data suffix) candidate.ref.through candidate.ref.chain := by
    rw [basis, cut, chain]
    exact SuccessorRun.installed11 row claim data suffix
  have keep : candidate.evidence.Retained t candidate.ref.through := by
    rw [basis]
    intro loss lost
    change none = some loss at lost
    cases lost
  obtain ⟨read, proof, step⟩ := (available.mpr delivered).trim
    (k := 1) (S := 2) (g := liveGen) (q := 11) HistoryA.inj
    (SuccessorRun.reachable11 row claim data suffix) installed
    (SuccessorRun.steps15 row claim data suffix) keep rfl (by decide) ⟨rfl, rfl⟩
    (Nat.le_of_eq cut.symm) (by decide : 11 ≤ 15) (by decide : 7 ≤ 12)
  refine ⟨read, proof, _, step, rfl, rfl, rfl, rfl, ?_, ?_⟩
  · intro n lo hi
    refine ⟨?_, rfl, ⟨2, rfl⟩, liveGen, rfl, 2, by decide, rfl, rfl, lo,
      Nat.le_trans hi (show 11 ≤ 15 by decide)⟩
    intro held
    exact Nat.not_succ_le_self 11 (Nat.le_trans (show 12 ≤ n from held.2.2.1) hi)
  · intro n lo hi
    exact ⟨⟨rfl, rfl, lo, hi⟩, rfl, rfl, Nat.le_trans (show 7 ≤ 12 by decide) lo, hi⟩

end

end RTDB.System.Multi.InterruptedPublication
