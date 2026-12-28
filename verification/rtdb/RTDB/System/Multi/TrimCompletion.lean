import RTDB.Log.Contract
import Logkeeper.Keeper.Publication
import RTDB.System.Multi.PhysicalRetirement
import RTDB.System.Multi.PublicationReentry

set_option autoImplicit false

namespace RTDB.System.Multi.PhysicalRetirement

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.WalRestart
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootDisk RootPolicy Transfer)
open _root_.Logkeeper.TrimRound (plan response deliver)
open _root_.Logkeeper.Keeper.Publication (Committer trim_sync)
open SuccessorRun (controlState liveGen)
open PublicationReentry (candidate steps22 reachable18 installed18)
open Reclaim.Replacement (Handoff finished)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)

private def loseTwo (u : Sys Nat Nat R Nat) : Sys Nat Nat R Nat :=
  { u with
    gone := fun j i => if j = 2 ∧ i = 2 then true else u.gone j i
    now := u.now + 1 }

/-- The same client silence is consistent with either synced prefix.
The second replay base agrees with the ideal trim, even before apply.
Projection assumes faithful Trimmed records for this slot, no extra
complete frames and a storage barrier that survives the crash. -/
theorem silent_sync :
    let ready := repair18 row boundary b suffix
    let before := ready.trimBase 1 2
    let after := (trimMember ready 1 2 18).trimBase 1 2
    response liveGen.members (fun _ => none) = false ∧ before < after ∧
    ∃ staged synced applied : Committer Nat,
      _root_.Logkeeper.Keeper.Publication.Reach (Committer.initial []) staged ∧
      _root_.Logkeeper.Keeper.Publication.Step staged synced ∧
      _root_.Logkeeper.Keeper.Publication.Step synced applied ∧
      staged.published = synced.published ∧
      staged.synced.foldl max before = before ∧ synced.synced.foldl max before = after ∧
      synced.published.foldl max before = before ∧ applied.published.foldl max before = after ∧
      applied.synced = synced.synced ∧ max (applied.synced.foldl max before) after = after := by
  intro ready before after
  have entry : before = 7 := (repaired_slots row boundary b suffix).1.firstBase
  have post : after = 19 := rfl
  rw [entry, post]
  exact ⟨rfl, by decide, trim_sync 7 18 (by decide)⟩

variable [DecidableEq R] {db : Core.Incarnation} {V : Type} {disk : RootDisk Nat (List R) V}
  {policy : RootPolicy Nat (List R)} {hash : V → List R} {noRoot root : List R}
  {numeric mask base : Nat} {obj : Object Nat (List R) V}

omit [DecidableEq R] in
private theorem bootHistory (t : Sys Nat Nat R Nat) :
    let u := removeSegment (trimMember t 1 2 18) 1
    let boot := reopened (loseTwo u) 1 2 0
    history boot = history t ∧ history (trimMember boot 3 2 18) = history boot ∧
      _root_.Logkeeper.TrimRound.slot boot 2 3 = slotReply t 3 :=
  ⟨rfl, rfl, rfl⟩

/- Keep the repaired state abstract. The proof uses its observed slot
values and the path from the witnessed checkpoint. It never needs the
representation of the control packets or of the repair loop. -/
private theorem roundAt (permission : Handoff ⟨db, 18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix numeric root mask base) obj)
    (s ready : Sys Nat Nat R Nat)
    (earlier : Steps HistoryA.hash [] (controlState row boundary b suffix 18) s)
    (repairPath : Steps HistoryA.hash [] s ready)
    (stable : history ready = history s)
    (slots : TrimFrame ready ∧ ready.gen 2 = some liveGen ∧ ready.Present 1 2 ∧
      ready.acc 1 2 = 22 ∧ ready.Present 3 2 ∧ ready.acc 3 2 = 18)
    (query : plan liveGen.members 2 liveGen.base 18
      (fun _ => slotReply ready) (fun _ => false) 0 3 = .send 18)
    (replied : response liveGen.members (fun k => if k = 1 then slotReply ready k else none) = true) :
    let one := trimMember ready 1 2 18
    let u := removeSegment one 1
    let boot := reopened (loseTwo u) 1 2 0
    let late := trimMember boot 3 2 18
    Step HistoryA.hash [] ready one ∧ Steps HistoryA.hash [] s u ∧
    CheckpointCovers HistoryA.hash [] u 18 ∧ Steps HistoryA.hash [] ready u ∧
    plan liveGen.members 2 liveGen.base (finished 11 18).floor
      (fun _ => slotReply ready) (fun _ => false) 0 3 = .send 18 ∧
    response liveGen.members (fun k => if k = 1 then slotReply one k else none) = true ∧
    Steps HistoryA.hash [] u boot ∧ history boot = history s ∧
    boot.trimBase 1 2 = 19 ∧ MemberHolds boot 3 2 18 ∧ SegmentOpenable boot 2 18 ∧
    Step HistoryA.hash [] boot late ∧ history late = history boot ∧
    CheckpointCovers HistoryA.hash [] late 18 ∧ ¬ SegmentOpenable late 2 18 ∧
    ∀ p, 18 < p → p ≤ 22 → MemberHolds late 1 2 p ∧ SegmentOpenable late 2 p := by
  intro one u boot late
  have ask : plan liveGen.members 2 liveGen.base (finished 11 18).floor
      (fun _ => slotReply ready) (fun _ => false) 0 3 = .send 18 := by
    rw [permission.floor]
    exact query
  have send := ask
  rw [permission.floor] at send
  have reach := reachable18 row boundary b suffix
  have basis := installed18 row boundary b suffix
  have path := earlier.trans repairPath
  obtain ⟨frame, gen, left, tip, right, through⟩ := slots
  have keep (t : Sys Nat Nat R Nat) (ok : t.lost 2 = none) :
      (candidate row boundary b suffix numeric root mask base).evidence.Retained t 18 := by
    intro loss recorded
    rw [ok] at recorded
    cases recorded
  have first : Step HistoryA.hash [] ready one :=
    deliver (g := liveGen) (k := 1) (S := 2) (q := 18) (quorum := 2)
      (sample := fun _ => slotReply ready) (extra := fun _ => false) HistoryA.inj reach basis path
      (keep ready frame.loss) gen (by decide) send (fun _ _ _ _ answer => answer)
      (Nat.le_trans (Nat.le_of_eq frame.firstBase) (by decide : 7 ≤ 19))
  obtain ⟨erase, drop, _, _, _, cover, _⟩ :=
    received.retire (S := 1) (sr := ⟨6, HistoryA.votes, 39⟩) HistoryA.inj reach basis
      (path.tail first) (keep one frame.loss) frame.closed (by decide : 6 ≤ 18)
  have retired : Steps HistoryA.hash [] ready u :=
    ((Steps.tail Steps.refl first).tail erase).tail drop
  have wipeTwo : Step HistoryA.hash [] u (loseTwo u) := .wipe _ 2 2 liveGen gen
  have crash : Step HistoryA.hash [] (loseTwo u) boot := .restart _ 1 2 0 (Nat.zero_le _)
  have reboot := (Steps.tail Steps.refl wipeTwo).tail crash
  have journal := bootHistory ready
  have last : Step HistoryA.hash [] boot late :=
    deliver (g := liveGen) (k := 3) (S := 2) (q := 18) (quorum := 2)
      (sample := fun _ => slotReply ready) (extra := fun _ => false) HistoryA.inj reach basis
      ((path.trans retired).trans reboot) (keep boot frame.loss) gen (by decide) send
      (fun _ _ _ _ answer => journal.2.2.trans answer)
      (Nat.le_trans (Nat.le_of_eq frame.thirdBase) (by decide : 7 ≤ 19))
  have held : MemberHolds boot 3 2 18 :=
    ⟨right.1, right.2, Nat.le_trans (Nat.le_of_eq frame.thirdBase) (by decide : 7 ≤ 18),
      Nat.le_of_eq through.symm⟩
  refine ⟨first, repairPath.trans retired, cover, retired, ask, replied, reboot,
    journal.1.trans stable, rfl, held,
    ⟨frame.kept, ⟨2, frame.live⟩, liveGen, gen, 3, by decide, held⟩, last, journal.2.1,
    ((cover.step wipeTwo).step crash).step last, ?_, ?_⟩
  · rintro ⟨_, _, g, hg, j, hj, _, alive, floor, _⟩
    have same : liveGen = g := Option.some.inj (gen.symm.trans hg)
    subst g
    change j ∈ [1,2,3] at hj
    simp at hj
    rcases hj with rfl | rfl | rfl
    · exact Nat.not_succ_le_self 18 floor
    · exact Bool.noConfusion (show true = false from alive)
    · exact Nat.not_succ_le_self 18 floor
  · intro p lo hi
    have tail : MemberHolds late 1 2 p := ⟨left.1, left.2, lo, Nat.le_trans hi (Nat.le_of_eq tip.symm)⟩
    exact ⟨tail, frame.kept, ⟨2, frame.live⟩, liveGen, gen, 1, by decide, tail⟩

/-- One broadcast, two delivery times. Only member one answers before
the client returns. After losing two and reopening one, a delayed trim
on three eliminates the remaining direct copy of eighteen. The control
suffix stays open on one. LK-16 still gates native predecessor removal. -/
theorem ordinary_round (permission : Handoff ⟨db, 18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix numeric root mask base) obj) :
    let s := controlState row boundary b suffix 22
    let ready := repair18 row boundary b suffix
    let one := trimMember ready 1 2 18
    let u := removeSegment one 1
    let boot := reopened (loseTwo u) 1 2 0
    let late := trimMember boot 3 2 18
    Step HistoryA.hash [] ready one ∧ Steps HistoryA.hash [] s u ∧
    CheckpointCovers HistoryA.hash [] u 18 ∧ Steps HistoryA.hash [] ready u ∧
    plan liveGen.members 2 liveGen.base (finished 11 18).floor
      (fun _ => slotReply ready) (fun _ => false) 0 3 = .send 18 ∧
    response liveGen.members (fun k => if k = 1 then slotReply one k else none) = true ∧
    Steps HistoryA.hash [] u boot ∧ history boot = history s ∧
    boot.trimBase 1 2 = 19 ∧ MemberHolds boot 3 2 18 ∧ SegmentOpenable boot 2 18 ∧
    Step HistoryA.hash [] boot late ∧ history late = history boot ∧
    CheckpointCovers HistoryA.hash [] late 18 ∧ ¬ SegmentOpenable late 2 18 ∧
    ∀ p, 18 < p → p ≤ 22 → MemberHolds late 1 2 p ∧ SegmentOpenable late 2 p := by
  have query := (ordinary_queries row boundary b suffix).2.2.2.2.2.2
  exact roundAt row boundary b suffix permission received
    (controlState row boundary b suffix 22) (repair18 row boundary b suffix)
    (steps22 row boundary b suffix) (repair_steps row boundary b suffix)
    (repair_frame row boundary b suffix).1 (repaired_slots row boundary b suffix)
    query.1 query.2.1

end
end RTDB.System.Multi.PhysicalRetirement
