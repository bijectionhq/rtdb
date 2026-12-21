import Logkeeper.InterruptedRecovery
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.RetirementA

set_option autoImplicit false

namespace RTDB.System.Multi.InterruptedPublication

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.InterruptedRecovery (transfer_iff)
open _root_.Logkeeper.Ideal
open RootPublication RetirementA

noncomputable section

/-- Prefixes of the same one-table recording as RootPublication.two_cuts.
The stored replay root changes *before* coverage and the register write.
Keep the actual cut still owed to the pending flush, including across B. -/
theorem replay_cuts :
    let old : Schedule.Stamp := ⟨6, 6, 220⟩
    let next : Schedule.Stamp := ⟨7, 8, 260⟩
    let opening : Schedule.RS := ⟨6, old, 0, 0, none, none, true, true⟩
    let first : Schedule.Root := ⟨6, 0, old, 0⟩
    let second : Schedule.Root := ⟨11, 0, next, 0⟩
    let log : List Schedule.Entry :=
      [.boundary, .tx (.at .terminal 260), .file .material, .publish first, .beacon,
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
    rw [transfer_iff _ _ _ held checked, atCut]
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

end

end RTDB.System.Multi.InterruptedPublication
