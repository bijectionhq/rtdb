import RTDB.Log.Contract
import Logkeeper.PhysicalRetirement
import RTDB.System.Multi.PublishedSuccessor
import RTDB.Reclaim.Log

set_option autoImplicit false

namespace RTDB.System.Multi.PhysicalRetirement

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (RootDisk RootPolicy Transfer lookup)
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
    cases lost
  have bound : (finished 0 11).floor ≤ x.candidate.ref.through := Nat.le_of_eq permission.floor
  have one : Step HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (trimmed x) :=
    (received.trim (k := 1) (S := 2) (g := liveGen) (q := (finished 0 11).floor)
      HistoryA.inj reach basis run keep rfl (by decide) ⟨rfl, rfl⟩ bound
      (by decide : 11 ≤ 15) (by decide : 7 ≤ 12)).2.2
  have kept : x.candidate.evidence.Retained (trimmed x) 11 := by
    intro loss lost
    change none = some loss at lost
    cases lost
  have «seal» : (trimmed x).sealed 1 = some ⟨6, HistoryA.votes, 39⟩ := rfl
  obtain ⟨erase, drop, _, closed, found, cover, agree⟩ :=
    received.retire HistoryA.inj reach basis (run.tail one) kept «seal» covered
  exact ⟨one, erase, drop, closed, found, cover, agree⟩

theorem path (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object) :
    Steps HistoryA.hash [] (through15 x.row x.first x.data x.suffix) (survivor x) := by
  obtain ⟨one, erase, drop, _⟩ := ordered x permission received (by decide : 6 ≤ 11)
  exact ((Steps.tail Steps.refl one).tail erase).tail drop

omit [DecidableEq R] in
private theorem history_retained (tip : Sys Nat Nat R Nat) :
    history (removeSegment (trimMember tip 1 2 11) 1) = history tip := rfl

omit [DecidableEq R] in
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
  refine ⟨rfl, rfl, rfl, history_retained (through15 x.row x.first x.data x.suffix), ?_, ?_⟩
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
      rw [ite_eq_right (fun h => other h.1.symm)]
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

open _root_.Logkeeper.TrimRound (queryBound query_reaches slot plan response)

/-- Best possible replies for live slots at a fixed cut. A missing slot
has no State reply (keeper/src/core/read.rs, read_durable_with_overlay).
This projection is for the hot segment without tombstones. -/
def slotReply (s : Sys Nat Nat R Nat) (k : Nat) : Option Nat :=
  slot s 2 k

/-- Even allowing lost replies and arbitrary reports from the two
created members, the ideal first step cannot be dispatched at this cut. -/
theorem dispatch_gap (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object) :
    let s := through15 x.row x.first x.data x.suffix
    Step HistoryA.hash [] s (trimmed x) ∧
    slotReply s 1 = some 15 ∧ slotReply s 2 = some 15 ∧ slotReply s 3 = none ∧
    ∀ reply : Nat → Option Nat, (∀ k, s.created k 2 = false → reply k = none) →
      queryBound reply liveGen.members x.candidate.ref.through = none := by
  intro s
  refine ⟨(ordered x permission received (by decide : 6 ≤ 11)).1, rfl, rfl, rfl, ?_⟩
  intro reply absent
  have missing := absent 3 rfl
  cases h : queryBound reply liveGen.members x.candidate.ref.through with
  | none => rfl
  | some bound =>
    obtain ⟨_, all⟩ := (query_reaches reply liveGen.members x.candidate.ref.through bound).mp
      ⟨bound, h, Nat.le_refl _⟩
    obtain ⟨_, answer, _⟩ := all 3 (by decide)
    rw [missing] at answer
    contradiction

/-- A contrasting continuation of the very same prefix. Creating a slot
alone leaves the bound below genesis. Five consecutive accepts enable
the full bound. Deliver the trim only to one, retire the predecessor
and wipe two as in one_loss.
Three can now open eleven, so the old negative observation cannot be
transported across the catch-up. No delivery or disk success is inferred. -/
theorem caught_up (permission : Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object) :
    let s := through15 x.row x.first x.data x.suffix
    ∃ created ready lost,
      Step HistoryA.hash [] s created ∧
      queryBound (slotReply created) liveGen.members 11 = some 6 ∧
      6 < liveGen.base ∧
      Steps HistoryA.hash [] created ready ∧
      history ready = history s ∧
      queryBound (slotReply ready) liveGen.members 11 = some 11 ∧
      Step HistoryA.hash [] ready (trimMember ready 1 2 11) ∧
      Step HistoryA.hash [] (trimMember ready 1 2 11) (eraseSegment (trimMember ready 1 2 11) 1) ∧
      Step HistoryA.hash [] (eraseSegment (trimMember ready 1 2 11) 1)
        (removeSegment (trimMember ready 1 2 11) 1) ∧
      Step HistoryA.hash [] (removeSegment (trimMember ready 1 2 11) 1) lost ∧
      ¬ SegmentOpenable (wipe x 2) 2 11 ∧
      history lost = history s ∧ lost.gone 2 2 = true ∧ MemberHolds lost 3 2 11 ∧ SegmentOpenable lost 2 11 := by
  intro s
  let created := { s with
    created := fun k i => if k = 3 ∧ i = 2 then true else s.created k i
    now := s.now + 1 }
  have create : Step HistoryA.hash [] s created :=
    .createMember _ 3 2 liveGen rfl (by decide) rfl rfl
  have start : Steps HistoryA.hash [] created created := .refl
  have seven := start.tail (.accept _ 3 2 2 7 (s.log 2 7) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 7 ≤ 15) rfl)
  have eight := seven.tail (.accept _ 3 2 2 8 (s.log 2 8) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 8 ≤ 15) rfl)
  have nine := eight.tail (.accept _ 3 2 2 9 (s.log 2 9) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 9 ≤ 15) rfl)
  have ten := nine.tail (.accept _ 3 2 2 10 (s.log 2 10) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 10 ≤ 15) rfl)
  have eleven := ten.tail (.accept _ 3 2 2 11 (s.log 2 11) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 11 ≤ 15) rfl)
  have run := (SuccessorRun.steps15 x.row x.first x.data x.suffix).trans
    ((Steps.tail Steps.refl create).trans eleven)
  have one := (received.trim (k := 1) (S := 2) (g := liveGen) (q := (finished 0 11).floor)
    HistoryA.inj (SuccessorRun.reachable11 x.row x.first x.data x.suffix)
    (SuccessorRun.installed11 x.row x.first x.data x.suffix) run
    (by intro loss lost; change none = some loss at lost; cases lost)
    rfl (by decide) ⟨rfl, rfl⟩ (Nat.le_of_eq permission.floor) (by decide : 11 ≤ 15)
    (by decide : 7 ≤ 12)).2.2
  obtain ⟨erase, drop, _⟩ := received.retire (S := 1) (sr := ⟨6, HistoryA.votes, 39⟩)
    HistoryA.inj (SuccessorRun.reachable11 x.row x.first x.data x.suffix)
    (SuccessorRun.installed11 x.row x.first x.data x.suffix) (run.tail one)
    (by intro loss lost; change none = some loss at lost; cases lost)
    rfl (by decide : 6 ≤ 11)
  have old := (one_loss x permission received 2 (by decide)).2.2.1
  refine ⟨created, _, _, create, rfl, by decide, eleven, rfl, rfl, one, erase, drop,
    .wipe _ 2 2 liveGen rfl, fun opened => old.mp opened rfl, rfl, rfl, ?_, ?_⟩
  · exact ⟨rfl, rfl, (by decide : 7 ≤ 11), Nat.le_refl 11⟩
  · exact ⟨rfl, ⟨2, rfl⟩, liveGen, rfl, 3, by decide, rfl, rfl,
      (by decide : 7 ≤ 11), Nat.le_refl 11⟩

open SuccessorRun (controlState)

omit [DecidableEq R]

variable (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/-- Replay the actual segment log on member three, starting with an
empty slot. No new writer report, commitment or application event. -/
private def repair : Nat → Sys Nat Nat R Nat
  | 0 =>
    let s := controlState row boundary b suffix 22
    { s with created := fun j i => if j = 3 ∧ i = 2 then true else s.created j i
             now := s.now + 1 }
  | n+1 =>
    _root_.Logkeeper.ControlPackets.accept (repair n) 2 3 (6+n+1)

private theorem repair_prefix (n : Nat) (bound : n ≤ 12) :
    let s := controlState row boundary b suffix 22
    let t := repair row boundary b suffix n
    Steps HistoryA.hash [] s t ∧ t.gen 2 = some liveGen ∧ t.Present 3 2 ∧
      t.fenced 3 2 = false ∧ t.acc 3 2 = 6+n ∧ t.wlen 2 = 22 := by
  induction n with
  | zero =>
    exact ⟨.tail .refl (.createMember _ 3 2 liveGen rfl (by decide) rfl rfl),
      rfl, ⟨rfl, rfl⟩, rfl, rfl, rfl⟩
  | succ n ih =>
    obtain ⟨path, gen, present, free, atN, len⟩ := ih (by omega)
    let t := repair row boundary b suffix n
    have step : Step HistoryA.hash [] t (repair row boundary b suffix (n+1)) :=
      .accept _ 3 2 2 (6+n+1) (t.log 2 (6+n+1)) liveGen gen (by decide) rfl present
        free (congrArg Nat.succ atN.symm) (by change 6+n+1 ≤ t.wlen 2; unfold t; rw [len]; omega) rfl
    exact ⟨path.tail step, gen, present, free, rfl, len⟩

def repair18 := repair row boundary b suffix 12

omit [DecidableEq R] in
theorem repair18_head :
    (repair18 row boundary b suffix).head = (controlState row boundary b suffix 22).head := by
  have h : ∀ n, (repair row boundary b suffix n).head =
      (controlState row boundary b suffix 22).head := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem controlState_head (n : Nat) :
    (controlState row boundary b suffix n).head = (SuccessorRun.takeover row).head := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem repair18_history :
    history (repair18 row boundary b suffix) = history (controlState row boundary b suffix 22) := by
  have h : ∀ n, history (repair row boundary b suffix n) =
      history (controlState row boundary b suffix 22) := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_installed :
    (repair18 row boundary b suffix).installed =
      (controlState row boundary b suffix 22).installed := by
  have h : ∀ n, (repair row boundary b suffix n).installed =
      (controlState row boundary b suffix 22).installed := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_gen :
    (repair18 row boundary b suffix).gen = (controlState row boundary b suffix 22).gen := by
  have h : ∀ n, (repair row boundary b suffix n).gen =
      (controlState row boundary b suffix 22).gen := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_lost :
    (repair18 row boundary b suffix).lost = (controlState row boundary b suffix 22).lost := by
  have h : ∀ n, (repair row boundary b suffix n).lost =
      (controlState row boundary b suffix 22).lost := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_sealed :
    (repair18 row boundary b suffix).sealed = (controlState row boundary b suffix 22).sealed := by
  have h : ∀ n, (repair row boundary b suffix n).sealed =
      (controlState row boundary b suffix 22).sealed := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_facts :
    (repair18 row boundary b suffix).facts = (controlState row boundary b suffix 22).facts := by
  have h : ∀ n, (repair row boundary b suffix n).facts =
      (controlState row boundary b suffix 22).facts := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_log :
    (repair18 row boundary b suffix).log = (controlState row boundary b suffix 22).log := by
  have h : ∀ n, (repair row boundary b suffix n).log =
      (controlState row boundary b suffix 22).log := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem controlState_installed (n : Nat) :
    (controlState row boundary b suffix n).installed = (SuccessorRun.takeover row).installed := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem controlState_gen (n : Nat) :
    (controlState row boundary b suffix n).gen = (SuccessorRun.takeover row).gen := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem controlState_lost (n : Nat) :
    (controlState row boundary b suffix n).lost = (SuccessorRun.takeover row).lost := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem controlState_sealed (n : Nat) :
    (controlState row boundary b suffix n).sealed = (SuccessorRun.takeover row).sealed := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem controlState_log1 (n : Nat) :
    (controlState row boundary b suffix n).log 1 = (SuccessorRun.takeover row).log 1 := by
  unfold controlState
  induction (n - 8) with
  | zero => rfl
  | succ k ih =>
    funext p
    have step : ∀ (s : Sys Nat Nat R Nat) (m : Nat) (v : R),
        (_root_.Logkeeper.ControlPackets.report s 2 m v HistoryA.votes).log 1 p = s.log 1 p := by
      intro s m v
      change (if (1 : Nat) = 2 ∧ p = s.wlen 2 + 1 then v else s.log 1 p) = s.log 1 p
      simp
    exact (step _ _ _).trans (congrFun ih p)

omit [DecidableEq R] in
theorem repair18_trimBase :
    (repair18 row boundary b suffix).trimBase = (controlState row boundary b suffix 22).trimBase := by
  have h : ∀ n, (repair row boundary b suffix n).trimBase =
      (controlState row boundary b suffix 22).trimBase := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem controlState_trimBase (n : Nat) :
    (controlState row boundary b suffix n).trimBase = (SuccessorRun.takeover row).trimBase := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem repair18_gone :
    (repair18 row boundary b suffix).gone = (controlState row boundary b suffix 22).gone := by
  have h : ∀ n, (repair row boundary b suffix n).gone =
      (controlState row boundary b suffix 22).gone := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem controlState_gone (n : Nat) :
    (controlState row boundary b suffix n).gone = (SuccessorRun.takeover row).gone := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem repair18_dropped :
    (repair18 row boundary b suffix).dropped = (controlState row boundary b suffix 22).dropped := by
  have h : ∀ n, (repair row boundary b suffix n).dropped =
      (controlState row boundary b suffix 22).dropped := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem controlState_dropped (n : Nat) :
    (controlState row boundary b suffix n).dropped = (SuccessorRun.takeover row).dropped := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem repair18_keys :
    (repair18 row boundary b suffix).keys = (controlState row boundary b suffix 22).keys := by
  have h : ∀ n, (repair row boundary b suffix n).keys =
      (controlState row boundary b suffix 22).keys := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem controlState_keys (n : Nat) :
    (controlState row boundary b suffix n).keys = (SuccessorRun.takeover row).keys := by
  unfold controlState
  induction (n - 8) with | zero => rfl | succ k ih => exact ih

omit [DecidableEq R] in
theorem repair18_created3 : (repair18 row boundary b suffix).created 3 2 = true :=
  (repair_prefix row boundary b suffix 12 (Nat.le_refl _)).2.2.1.1

omit [DecidableEq R] in
theorem repair18_acc3 : (repair18 row boundary b suffix).acc 3 2 = 18 :=
  (repair_prefix row boundary b suffix 12 (Nat.le_refl _)).2.2.2.2.1

omit [DecidableEq R] in
theorem repair18_wlen2 : (repair18 row boundary b suffix).wlen 2 = 22 :=
  (repair_prefix row boundary b suffix 12 (Nat.le_refl _)).2.2.2.2.2

omit [DecidableEq R] in
theorem repair18_fenced3 : (repair18 row boundary b suffix).fenced 3 2 = false :=
  (repair_prefix row boundary b suffix 12 (Nat.le_refl _)).2.2.2.1

omit [DecidableEq R] in
theorem repair18_wcommit :
    (repair18 row boundary b suffix).wcommit = (controlState row boundary b suffix 22).wcommit := by
  have h : ∀ n, (repair row boundary b suffix n).wcommit =
      (controlState row boundary b suffix 22).wcommit := by
    intro n; induction n with | zero => rfl | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_created_ne {k : Nat} (hk : k ≠ 3) :
    (repair18 row boundary b suffix).created k 2 = (controlState row boundary b suffix 22).created k 2 := by
  have h : ∀ n, (repair row boundary b suffix n).created k 2 =
      (controlState row boundary b suffix 22).created k 2 := by
    intro n; induction n with
    | zero => simp [repair, hk]
    | succ n ih => exact ih
  exact h 12

omit [DecidableEq R] in
theorem repair18_acc_ne {k : Nat} (hk : k ≠ 3) :
    (repair18 row boundary b suffix).acc k 2 = (controlState row boundary b suffix 22).acc k 2 := by
  have h : ∀ n, (repair row boundary b suffix n).acc k 2 =
      (controlState row boundary b suffix 22).acc k 2 := by
    intro n; induction n with | zero => rfl | succ n ih => simp [repair, _root_.Logkeeper.ControlPackets.accept, hk, ih]
  exact h 12

/-- Creating and filling member three changes neither the journal nor
the writer partition. The statement covers every prefix of the repair. -/
private theorem repair_fixed (n : Nat) :
    let s := controlState row boundary b suffix 22
    let t := repair row boundary b suffix n
    history t = history s ∧ t.installed = s.installed ∧ t.gen = s.gen := by
  induction n with
  | zero =>
    have create (s : Sys Nat Nat R Nat) :
        let t := { s with
          created := fun j i => if j = 3 ∧ i = 2 then true else s.created j i
          now := s.now + 1 }
        history t = history s ∧ t.installed = s.installed ∧ t.gen = s.gen :=
      ⟨rfl, rfl, rfl⟩
    exact create _
  | succ n ih =>
    have accept (s : Sys Nat Nat R Nat) (p : Nat) :
        let t := _root_.Logkeeper.ControlPackets.accept s 2 3 p
        history t = history s ∧ t.installed = s.installed ∧ t.gen = s.gen :=
      ⟨rfl, rfl, rfl⟩
    have same := accept (repair row boundary b suffix n) (6+n+1)
    exact ⟨same.1.trans ih.1, same.2.1.trans ih.2.1, same.2.2.trans ih.2.2⟩

theorem repair_frame :
    let s := controlState row boundary b suffix 22
    let t := repair18 row boundary b suffix
    history t = history s ∧ t.installed = s.installed ∧ t.gen = s.gen :=
  repair_fixed row boundary b suffix 12

/-- The last repair acceptance records the writer's reported tip, even
though the repairing member has received only positions through eighteen. -/
theorem repair_observed :
    (repair18 row boundary b suffix).cseen 3 2 = 22 := by
  have reached : Reachable HistoryA.hash [] (controlState row boundary b suffix 22) :=
    ((SuccessorRun.readyAt row boundary b suffix 8 (Nat.le_refl _)).steps
      HistoryA.hash [] suffix 14 (by decide)).reachable (SuccessorRun.reachable row boundary b)
  have before := (repair_prefix row boundary b suffix 11 (by decide)).1.reachable reached
  have observed (t : Sys Nat Nat R Nat) (reach : Reachable HistoryA.hash [] t)
      (commit : t.wcommit 2 = 22) :
      (_root_.Logkeeper.ControlPackets.accept t 2 3 18).cseen 3 2 = 22 :=
    (Nat.max_eq_right ((reachable_inv HistoryA.inj reach).cseen_le 3 2)).trans commit
  exact observed (repair row boundary b suffix 11) before rfl

omit [DecidableEq R] in
theorem repair18_cseen3 : (repair18 row boundary b suffix).cseen 3 2 = 22 :=
  repair_observed row boundary b suffix

theorem repair_steps :
    Steps HistoryA.hash [] (controlState row boundary b suffix 22)
      (repair18 row boundary b suffix) :=
  (repair_prefix row boundary b suffix 12 (Nat.le_refl _)).1

/-- The projections consulted by delayed delivery and restart. None
requires replaying the contents of the preceding publication packets. -/
structure TrimFrame (s : Sys Nat Nat R Nat) : Prop where
  loss : s.lost 2 = none
  closed : s.sealed 1 = some ⟨6, HistoryA.votes, 39⟩
  firstBase : s.trimBase 1 2 = 7
  thirdBase : s.trimBase 3 2 = 7
  live : s.keys 2 = .live 2
  kept : s.dropped 2 = false

private theorem packetFrame (n : Nat) :
    TrimFrame (controlState row boundary b suffix n) := by
  unfold controlState
  induction n - 8 with
  | zero => exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩
  | succ _ h => exact ⟨h.loss, h.closed, h.firstBase, h.thirdBase, h.live, h.kept⟩

private theorem repairFrame (n : Nat) :
    let t := repair row boundary b suffix n
    TrimFrame t ∧ t.Present 1 2 ∧ t.acc 1 2 = 22 := by
  induction n with
  | zero =>
    have h := packetFrame row boundary b suffix 22
    have ready := SuccessorRun.readyAt row boundary b suffix 22 (by decide)
    exact ⟨⟨h.loss, h.closed, h.firstBase, h.thirdBase, h.live, h.kept⟩,
      ⟨ready.present₁.1, ready.present₁.2⟩, ready.first⟩
  | succ _ ih =>
    obtain ⟨h, present, accepted⟩ := ih
    exact ⟨⟨h.loss, h.closed, h.firstBase, h.thirdBase, h.live, h.kept⟩,
      ⟨present.1, present.2⟩, accepted⟩

theorem repaired_slots :
    let t := repair18 row boundary b suffix
    TrimFrame t ∧ t.gen 2 = some liveGen ∧ t.Present 1 2 ∧ t.acc 1 2 = 22 ∧
      t.Present 3 2 ∧ t.acc 3 2 = 18 := by
  obtain ⟨h, first, tip⟩ := repairFrame row boundary b suffix 12
  obtain ⟨_, gen, third, _, prefixLen, _⟩ := repair_prefix row boundary b suffix 12 (Nat.le_refl _)
  exact ⟨h, gen, first, tip, third, prefixLen⟩

/-- Only the last full sample may be used. Even an earlier full bound
is discarded if the injected extra query gets an incomplete quorum.
A reply on the trim RPC itself is a different observation. -/
theorem ordinary_queries :
    let s := controlState row boundary b suffix 22
    let ready := repair18 row boundary b suffix
    let ask := fun sample extra => plan liveGen.members 2 liveGen.base 18 sample extra 0 3
    let quiet := fun _ : Nat => false
    let one := fun k => if k = 1 then slotReply ready k else none
    ask (fun _ => one) quiet = .unreachable ∧
    ask (fun _ => slotReply s) quiet = .deferred ∧
    ask (fun _ => slotReply (repair row boundary b suffix 0)) quiet = .deferred ∧
    ask (fun _ => slotReply (repair row boundary b suffix 1)) quiet = .send 7 ∧
    ask (fun i => slotReply (if i = 0 then repair row boundary b suffix 1 else ready)) quiet =
      .send 18 ∧
    ask (fun i => slotReply (if i = 0 then ready else s)) (fun _ => true) = .deferred ∧
    ask (fun _ => slotReply ready) quiet = .send 18 ∧
    response liveGen.members one = true ∧ response liveGen.members (fun _ => none) = false :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

end
end RTDB.System.Multi.PhysicalRetirement
