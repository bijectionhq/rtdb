import Logkeeper.PhysicalRetirement
import RTDB.System.Multi.PublishedSuccessor
import RTDB.Reclaim.Log

set_option autoImplicit false

namespace RTDB.System.Multi.PhysicalRetirement

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open SuccessorRun (through15 liveGen)
open Reclaim.Replacement (Handoff finished)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type} (x : PublishedSuccessor.Input R)

def trimmed := trimMember (through15 x.row x.first x.data x.suffix) 1 2 11

def survivor := removeSegment (trimmed x) 1

variable [DecidableEq R] {db : Core.Incarnation}
  {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
  {policy : RootPolicy Nat (List R)} {noRoot : List R}

/-- The released floor drives one trim. The subsequent ideal steps
consume the same observed checkpoint across both halves of Drop.
This is the Logkeeper projection only. LK-16 still requires the separate
sealed registration at six, archive and suspension checks for live dispatch. -/
theorem ordered (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object)
    (covered : 6 ≤ x.candidate.ref.through) :
    Step HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (trimmed x) ∧
    Step HistoryA.hash [] (trimmed x) (eraseSegment (trimmed x) 1) ∧
    Step HistoryA.hash [] (eraseSegment (trimmed x) 1) (survivor x) ∧
    (∀ p, ¬ SegmentOpenable (eraseSegment (trimmed x) 1) 1 p) ∧
    lookup disk x.candidate.ref = some x.object.fetch ∧
    CheckpointCovers HistoryA.hash [] (survivor x) 11 ∧
    Agree (history (survivor x))
      (history (SuccessorRun.through11 x.row x.first x.data x.suffix)) 11 := by
  have reach := SuccessorRun.reachable11 x.row x.first x.data x.suffix
  have basis := SuccessorRun.installed11 x.row x.first x.data x.suffix
  have run := SuccessorRun.steps15 x.row x.first x.data x.suffix
  have keep : x.candidate.evidence.Retained (through15 x.row x.first x.data x.suffix) 11 := by
    intro loss lost
    change none = some loss at lost
    contradiction
  have bound : (finished 0 11).floor ≤ x.candidate.ref.through := permission.floor.le
  have one : Step HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (trimmed x) :=
    (received.trim (k := 1) (S := 2) (g := liveGen) (q := (finished 0 11).floor)
      HistoryA.inj reach basis run keep rfl (by decide) ⟨rfl, rfl⟩ bound
      (by decide : 11 ≤ 15) (by decide : 7 ≤ 12)).2.2
  have kept : x.candidate.evidence.Retained (trimmed x) 11 := by
    intro loss lost
    change none = some loss at lost
    contradiction
  have seal : (trimmed x).sealed 1 = some ⟨6, HistoryA.votes, 39⟩ := rfl
  obtain ⟨erase, drop, _, closed, found, cover, agree⟩ :=
    received.retire HistoryA.inj reach basis (run.tail one) kept seal covered
  exact ⟨one, erase, drop, closed, found, cover, agree⟩

theorem path (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object) :
    Steps HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (survivor x) := by
  obtain ⟨one, erase, drop, _⟩ := ordered x permission received (by decide : 6 ≤ 11)
  exact ((Steps.tail Steps.refl one).tail erase).tail drop

/-- Neither the key-only cut nor the final state changes the other
voter's base. The old prefix is still physically readable there. -/
theorem material :
    (eraseSegment (trimmed x) 1).dropped 1 = false ∧
    (survivor x).keys 1 = .deleted ∧ (survivor x).dropped 1 = true ∧
    history (survivor x) = x.rows ∧
    (∀ p, 7 ≤ p → p ≤ 11 → ¬ MemberHolds (survivor x) 1 2 p ∧
      MemberHolds (survivor x) 2 2 p ∧ SegmentOpenable (survivor x) 2 p) ∧
    ∀ p, 12 ≤ p → p ≤ 15 → MemberHolds (survivor x) 1 2 p ∧
      MemberHolds (survivor x) 2 2 p := by
  refine ⟨rfl, rfl, rfl, rfl, ?_, ?_⟩
  · intro p lo hi
    have held : MemberHolds (survivor x) 2 2 p :=
      ⟨rfl, rfl, lo, Nat.le_trans hi (by decide : 11 ≤ 15)⟩
    refine ⟨?_, held, rfl, ⟨2, rfl⟩, liveGen, rfl, 2, by decide, held⟩
    intro bad
    exact Nat.not_succ_le_self 11 (Nat.le_trans (show 12 ≤ p from bad.2.2.1) hi)
  · intro p lo hi
    exact ⟨⟨rfl, rfl, lo, hi⟩, rfl, rfl, Nat.le_trans (by decide : 7 ≤ 12) lo, hi⟩

/-- Any one wiped member. Losing voter two specifically distinguishes
direct opening from checkpoint coverage, even below the loss budget. -/
def wipe (k : Nat) : Sys Nat Nat R Nat :=
  { survivor x with
    gone := fun j i => if j = k ∧ i = 2 then true else (survivor x).gone j i
    now := (survivor x).now + 1 }

theorem one_loss (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object)
    (k : Nat) (member : k ∈ liveGen.members) :
    Step HistoryA.hash [] (survivor x) (wipe x k) ∧
    CheckpointCovers HistoryA.hash [] (wipe x k) 11 ∧
    (SegmentOpenable (wipe x k) 2 11 ↔ k ≠ 2) ∧
    ∃ j ∈ liveGen.members, ∀ p, 12 ≤ p → p ≤ 15 →
      MemberHolds (wipe x k) j 2 p ∧ SegmentOpenable (wipe x k) 2 p := by
  have loss : Step HistoryA.hash [] (survivor x) (wipe x k) :=
    .wipe _ k 2 liveGen rfl
  have reach := ((path x permission received).tail loss).reachable
    (SuccessorRun.reachable15 x.row x.first x.data x.suffix)
  have cover := (ordered x permission received (by decide : 6 ≤ 11)).2.2.2.2.2.1
  refine ⟨loss, cover.step loss, ?_, ?_⟩
  · constructor
    · rintro ⟨_, _, g, hg, j, hj, created, alive, floor, _⟩ rfl
      have same : liveGen = g := Option.some.inj hg
      subst g
      change j ∈ [1,2,3] at hj
      simp at hj
      rcases hj with rfl | rfl | rfl
      · exact Nat.not_succ_le_self 11 floor
      · exact Bool.noConfusion (show true = false from alive)
      · exact Bool.noConfusion (show false = true from created)
    · intro other
      refine ⟨rfl, ⟨2, rfl⟩, liveGen, rfl, 2, by decide, rfl, ?_,
        (by decide : 7 ≤ 11), (by decide : 11 ≤ 15)⟩
      change (if 2 = k ∧ (2 : Nat) = 2 then true else false) = false
      rw [if_neg (fun h => other h.1.symm)]
  · have few : ¬ Quorum liveGen.members (fun j => (wipe x k).gone j 2) := by
      change k ∈ [1,2,3] at member
      simp at member
      change ¬ Quorum [1,2,3] (fun j => if j = k ∧ (2 : Nat) = 2 then true else false)
      rcases member with rfl | rfl | rfl <;> unfold Quorum <;> decide
    have committed : Committed (wipe x k) 2 15 :=
      SuccessorRun.committed15 x.row x.first x.data x.suffix
    refine surviving_voter (S := 2) (g := liveGen) HistoryA.inj reach rfl rfl
      (by decide : 7 ≤ 15) committed few ?_
    intro j hj _ _
    change j ∈ [1,2,3] at hj
    simp at hj
    rcases hj with rfl | rfl | rfl
    · exact Nat.le_refl 12
    · exact (by decide : 7 ≤ 12)
    · exact (by decide : 7 ≤ 12)

end
end RTDB.System.Multi.PhysicalRetirement
