import RTDB.System.Multi.RepairedReentry
import RTDB.System.Multi.RegisteredTrim

set_option autoImplicit false

namespace RTDB.System.Multi.RepeatedFaults

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootDisk RootPolicy Transfer)
open _root_.Logkeeper.ControlPackets (accept)
open SuccessorRun (controlState liveGen)
open ThirdTenure (Keeper)
open RecoveryLoss (wipe partialState)
open RecoveredImage (DirectCut PacketCut)
open RepairedReentry (sent)
open RegisteredTrim (tip24)

noncomputable section
set_option maxRecDepth 32768
set_option maxHeartbeats 500000

variable {R D : Type} {s : Keeper R} {ps : List (BatchSeal D)} {floor : Nat}

/-- Recompute redundancy on the actual intermediate state. The two owners
may differ from row to row. Earlier losses are already reflected in holds. -/
theorem renewed {start tip : Nat} (gen : s.gen 2 = some liveGen)
    (live : s.dropped 2 = false) (key : KeyOpenable s 2)
    (cut : PacketCut start ps floor)
    (copies : ∀ p, floor < p → p ≤ tip →
      ∃ j ∈ liveGen.members, ∃ k ∈ liveGen.members,
        j ≠ k ∧ MemberHolds s j 2 p ∧ MemberHolds s k 2 p) (loss : Nat) :
    Step HistoryA.hash [] s (wipe s loss) ∧ DirectCut (wipe s loss) 2 start tip ps floor := by
  refine ⟨.wipe _ loss 2 liveGen gen, cut, ?_⟩
  intro p lo hi
  obtain ⟨j, jm, k, km, different, left, right⟩ := copies p lo hi
  have keep (i : Nat) (other : i ≠ loss) (h : MemberHolds s i 2 p) :
      MemberHolds (wipe s loss) i 2 p := by
    refine ⟨h.1, ?_, h.2.2⟩
    change (if i = loss ∧ (2 : Nat) = 2 then true else s.gone i 2) = false
    rw [ite_eq_right (fun eq => other eq.1)]
    exact h.2.1
  refine ⟨live, key, liveGen, gen, ?_⟩
  by_cases hit : j = loss
  · exact ⟨k, km, keep k (fun e => different (hit.trans e.symm)) right⟩
  · exact ⟨j, jm, keep j hit left⟩

/-- Delayed segment-two accepts after the successor has taken over.
Only the unfenced third slot is used. -/
def repair (t : Keeper R) : Nat → Keeper R
  | 0 => wipe t 1
  | i+1 => accept (repair t i) 2 3 (18+i+1)

variable (row : Nat → R) (boundary b : R) (suffix : Nat → R) (first data : R)

/-- A delayed acceptance preserves the third member's observation of the writer tip.
This remains true for every prefix, even after losing the other original voter. -/
private theorem reported (t : Keeper R) (known : t.cseen 3 2 = 22) (counted : t.wcommit 2 = 22)
    (i : Nat) :
    let u := repair t i
    u.cseen 3 2 = 22 ∧ (wipe u 2).cseen 3 2 = 22 ∧ u.wcommit 2 = 22 := by
  induction i with
  | zero => exact ⟨known, known, counted⟩
  | succ i ih =>
    have seen : max ((repair t i).cseen 3 2) ((repair t i).wcommit 2) = 22 := by
      rw [ih.1, ih.2.2, Nat.max_self]
    exact ⟨seen, seen, ih.2.2⟩

private theorem prefixPath (i : Nat) (bound : i ≤ 4) :
    let t := tip24 row boundary b suffix first data
    let u := repair t i
    Steps HistoryA.hash [] (wipe t 1) u ∧ u.gen 2 = some liveGen ∧
      u.Present 3 2 ∧ u.fenced 3 2 = false ∧ u.acc 3 2 = 18+i ∧ u.wlen 2 = 22 := by
  induction i with
  | zero => exact ⟨.refl, rfl, ⟨rfl, rfl⟩, rfl, rfl, rfl⟩
  | succ i ih =>
    obtain ⟨path, gen, present, free, atI, len⟩ := ih (by omega)
    let u := repair (tip24 row boundary b suffix first data) i
    have next : Step HistoryA.hash [] u (accept u 2 3 (18+i+1)) :=
      .accept _ 3 2 2 (18+i+1) (u.log 2 (18+i+1)) liveGen gen (by decide)
        rfl present free (congrArg Nat.succ atI.symm)
        (by change 18+i+1 ≤ u.wlen 2; unfold u; rw [len]; omega) rfl
    exact ⟨path.tail next, gen, present, free, rfl, len⟩

/-- Both branches retain the actual successor pair. The old logical prefix
and the two certified cuts are historical evidence only. -/
def Retained (t : Keeper R) : Prop :=
  CheckpointCovers HistoryA.hash [] t 18 ∧ CheckpointCovers HistoryA.hash [] t 20 ∧
  Acked t 2 22 ∧ Agree (history t) (history (partialState row boundary b suffix)) 22 ∧
  PacketRun HistoryA.hash [] (t.log 2) 18 22 (sent row boundary b suffix) ∧
  (∃ sr, t.sealed 2 = some sr ∧ sr.E = 22 ∧ sr.F = HistoryA.votes) ∧
  (¬ ∃ other, t.sealed 2 = some other ∧ other.E ≤ 20) ∧
  t.cseen 3 2 = 22 ∧ t.gone 1 2 = true ∧
  (∀ q, ¬ RepeatedFence.Input HistoryA.hash [] t 2 q 22) ∧
  ThirdTenure.Synchronized t 22 24 ∧ history t 23 = first ∧ history t 24 = data ∧
  (∀ p, MemberHolds t 1 3 p ↔ 23 ≤ p ∧ p ≤ 24) ∧
  (∀ p, MemberHolds t 2 3 p ↔ 23 ≤ p ∧ p ≤ 24) ∧
  (∀ p, ¬ MemberHolds t 3 3 p)

private theorem retained {t : Keeper R}
    (input : ThirdTenure.Input (partialState row boundary b suffix) 22)
    (path : Steps HistoryA.hash [] (ThirdTenure.installed (partialState row boundary b suffix) 22) t)
    (covered : CheckpointCovers HistoryA.hash [] t 20)
    (run : PacketRun HistoryA.hash [] (t.log 2) 18 22 (sent row boundary b suffix))
    (seen : t.cseen 3 2 = 22) (lost : t.gone 1 2 = true)
    (sync : ThirdTenure.Synchronized t 22 24)
    (a : history t 23 = first) (b24 : history t 24 = data)
    (lo₁ : t.trimBase 1 3 = 23) (lo₂ : t.trimBase 2 3 = 23)
    (empty : t.created 3 3 = false) :
    Retained row boundary b suffix first data t := by
  obtain ⟨_, ack, same, _⟩ := ThirdTenure.predecessor input path
  let s := partialState row boundary b suffix
  let time := (Successor.prepared (ThirdTenure.collected s) 2 3 22 49 3 3).now
  have prior : (ThirdTenure.installed s 22).sealed 2 = some ⟨22, HistoryA.votes, time⟩ := rfl
  obtain ⟨sealedAt, short⟩ := _root_.Logkeeper.RecurringPublication.sealed_guard
    (E := 22) (floor := 20) HistoryA.inj ((ThirdTenure.path input).reachable input.reached)
    path prior rfl (by decide)
  obtain ⟨stamp, ready⟩ := sync
  refine ⟨covered.mono (by decide), covered, ack, same, run,
    ⟨⟨22, HistoryA.votes, time⟩, sealedAt, rfl, rfl⟩, short,
    seen, lost, ?_, ⟨stamp, ready⟩, a, b24, ?_, ?_, ?_⟩
  · intro q h
    have present := (RepairedReentry.fixedPair h 1 (by decide) rfl).1
    exact Bool.noConfusion (lost.symm.trans present.2)
  · intro p
    rw [← lo₁, ← ready.first]
    exact ⟨fun h => h.2.2, fun h => ⟨ready.present₁.1, ready.present₁.2, h⟩⟩
  · intro p
    rw [← lo₂, ← ready.second]
    exact ⟨fun h => h.2.2, fun h => ⟨ready.present₂.1, ready.present₂.2, h⟩⟩
  · exact fun _ h => Bool.noConfusion (h.1.symm.trans empty)

/-- Exact pre- and post-loss inventory of segment two. The selected second
loss hits member two. Member one is already gone. -/
def Inventory (u : Keeper R) (n : Nat) : Prop :=
  u.gen 2 = some liveGen ∧ u.dropped 2 = false ∧ KeyOpenable u 2 ∧
  u.gone 1 2 = true ∧ u.Present 2 2 ∧ u.Present 3 2 ∧
  u.trimBase 2 2 = 7 ∧ u.acc 2 2 = 22 ∧ u.trimBase 3 2 = 7 ∧ u.acc 3 2 = n

theorem Inventory.after {u : Keeper R} {n : Nat} (h : Inventory u n) (p : Nat) :
    SegmentOpenable (wipe u 2) 2 p ↔ 7 ≤ p ∧ p ≤ n := by
  obtain ⟨gen, live, key, gone, _, three, _, _, base, last⟩ := h
  constructor
  · rintro ⟨_, _, g, hg, j, hj, _, alive, lo, hi⟩
    have eq := Option.some.inj (gen.symm.trans hg)
    subst g
    change j ∈ [1,2,3] at hj
    simp at hj
    rcases hj with rfl | rfl | rfl
    · exact (Bool.noConfusion (gone.symm.trans alive))
    · exact (Bool.noConfusion (show true = false from alive))
    · exact ⟨Nat.le_trans (Nat.le_of_eq base.symm) lo, Nat.le_trans hi (Nat.le_of_eq last)⟩
  · rintro ⟨lo, hi⟩
    exact ⟨live, key, liveGen, gen, 3, by decide, three.1, three.2,
      Nat.le_trans (Nat.le_of_eq base) lo, Nat.le_trans hi (Nat.le_of_eq last.symm)⟩

/-- At every proper packet cut the last row is necessary. Completing
the repair suffices even if the second loss hits another member. -/
theorem Inventory.budget {u : Keeper R} {i : Nat} (h : Inventory u (18+i))
    (bound : i ≤ 4) (cut : PacketCut 18 ps floor) (lo : 18 ≤ floor) (hi : floor < 22) :
    DirectCut u 2 18 22 ps floor ∧
    (DirectCut (wipe u 2) 2 18 22 ps floor ↔ i = 4) ∧
    (i = 4 → ∀ k, Step HistoryA.hash [] u (wipe u k) ∧
      DirectCut (wipe u k) 2 18 22 ps floor) := by
  have after := h.after 22
  obtain ⟨gen, live, key, _, two, three, b₂, e₂, b₃, e₃⟩ := h
  have holds (p : Nat) (left : floor < p) (right : p ≤ 22) : MemberHolds u 2 2 p :=
    ⟨two.1, two.2, by omega, by omega⟩
  have all (full : i = 4) (k : Nat) :=
    renewed (tip := 22) gen live key cut (fun p left right =>
      ⟨2, by decide, 3, by decide, by decide, holds p left right,
        three.1, three.2, by omega, by omega⟩) k
  refine ⟨⟨cut, fun p left right => ⟨live, key, liveGen, gen, 2, by decide,
    holds p left right⟩⟩, ⟨?_, fun full => (all full 2).2⟩, all⟩
  intro direct
  have last := (after.mp (direct.2 22 hi (Nat.le_refl _))).2
  omega

variable [DecidableEq R] {V : Type} {disk : RootDisk Nat (List R) V}
  {policy : RootPolicy Nat (List R)} {hash : V → List R} {noRoot root : List R}
  {numeric mask base : Nat} {obj : Object Nat (List R) V} {db : Core.Incarnation}

/-- A common lawful prefix for every interruption, including just before
the last delayed accept. The two wipes affect only old segment slots. -/
theorem ordinary (permission : Reclaim.Replacement.Handoff ⟨db,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (PublicationReentry.candidate row boundary b suffix numeric root mask base) obj) :
    let s := partialState row boundary b suffix
    let t := tip24 row boundary b suffix first data
    let ps := sent row boundary b suffix
    Steps HistoryA.hash [] (controlState row boundary b suffix 22) s ∧
    ThirdTenure.Input s 22 ∧ Steps HistoryA.hash [] s (ThirdTenure.installed s 22) ∧
    Steps HistoryA.hash [] (ThirdTenure.installed s 22) t ∧
    (∀ p, MemberHolds t 1 2 p ↔ 19 ≤ p ∧ p ≤ 22) ∧
    Step HistoryA.hash [] t (wipe t 1) ∧
    ∀ i, i ≤ 4 →
      let u := repair t i
      Steps HistoryA.hash [] (wipe t 1) u ∧
      (i < 4 → Step HistoryA.hash [] u (repair t (i+1))) ∧ Step HistoryA.hash [] u (wipe u 2) ∧
      Inventory u (18+i) ∧ Retained row boundary b suffix first data u ∧
      Retained row boundary b suffix first data (wipe u 2) ∧
      history (wipe u 2) = history t ∧
      ∀ f, f = 18 ∨ f = 20 →
        DirectCut u 2 18 22 ps f ∧
        (DirectCut (wipe u 2) 2 18 22 ps f ↔ i = 4) ∧
        (i = 4 → ∀ k, Step HistoryA.hash [] u (wipe u k) ∧
          DirectCut (wipe u k) 2 18 22 ps f) := by
  intro s t ps
  obtain ⟨path, input, _⟩ := RepairedReentry.handoff row boundary b suffix permission received
  obtain ⟨a, ready, _⟩ := ThirdTenure.packet (ThirdTenure.initial input) first (by decide)
  obtain ⟨b24, sync, _⟩ := ThirdTenure.packet ready data (by decide)
  have reports : Steps HistoryA.hash [] (ThirdTenure.installed s 22) t := a.trans b24
  have firstLoss : Step HistoryA.hash [] t (wipe t 1) := .wipe _ 1 2 liveGen rfl
  have cut20 : CheckpointCovers HistoryA.hash [] (controlState row boundary b suffix 20) 20 :=
    CheckpointCovers.of_verified HistoryA.inj (PublicationReentry.reachable20 row boundary b suffix)
      (PublicationReentry.page20 row boundary b suffix).verified (Nat.le_refl 20)
  have to22 : Steps HistoryA.hash [] (controlState row boundary b suffix 20)
      (controlState row boundary b suffix 22) :=
    (SuccessorRun.readyAt row boundary b suffix 20 (by decide)).steps HistoryA.hash [] suffix 2 (by decide)
  have cover := cut20.later ((to22.trans path).trans (ThirdTenure.path input))
  refine ⟨path, input, ThirdTenure.path input, reports,
    fun _ => ⟨fun h => h.2.2, fun h => ⟨rfl, rfl, h⟩⟩, firstLoss, ?_⟩
  intro i bound u
  obtain ⟨run, gen, present, free, atI, len⟩ := prefixPath row boundary b suffix first data i bound
  have next (more : i < 4) : Step HistoryA.hash [] u (repair t (i+1)) :=
    .accept _ 3 2 2 (18+i+1) (u.log 2 (18+i+1)) liveGen gen (by decide)
      rfl present free (congrArg Nat.succ atI.symm)
      (by change 18+i+1 ≤ u.wlen 2; change u.wlen 2 = 22 at len; omega) rfl
  have secondLoss : Step HistoryA.hash [] u (wipe u 2) := .wipe _ 2 2 liveGen gen
  have before := (reports.tail firstLoss).trans run
  have after := before.tail secondLoss
  have inherited (p : Keeper R) (known : p.cseen 3 2 = 22) (counted : p.wcommit 2 = 22) :
      let v := ThirdTenure.installed p 22
      let w := _root_.Logkeeper.ControlPackets.report v 3 22 first HistoryA.votes
      let t := _root_.Logkeeper.ControlPackets.report w 3 23 data HistoryA.votes
      t.cseen 3 2 = 22 ∧ t.wcommit 2 = 22 :=
    ⟨known, counted⟩
  have info := inherited s (RepairedReentry.distinct row boundary b suffix).2.2.2 input.counted
  have seen := reported t info.1 info.2 i
  have casesI : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 := by omega
  have inv : Inventory u (18+i) := by
    rcases casesI with rfl | rfl | rfl | rfl | rfl <;>
      exact ⟨gen, rfl, ⟨2, rfl⟩, rfl, ⟨rfl, rfl⟩, present, rfl, rfl, rfl, atI⟩
  obtain ⟨stamp, h⟩ := sync
  refine ⟨run, next, secondLoss, inv, ?_, ?_, ?_, ?_⟩
  · rcases casesI with rfl | rfl | rfl | rfl | rfl <;>
      exact retained row boundary b suffix first data input before (cover.later before)
        (RepairedReentry.partition row boundary b suffix) seen.1 rfl
        ⟨stamp, h.hot, h.version, h.won, h.gen, h.majority, h.pair, h.left, h.right,
          ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, rfl, rfl, h.tip, rfl, rfl, h.base, h.counted⟩
        rfl rfl rfl rfl rfl
  · rcases casesI with rfl | rfl | rfl | rfl | rfl <;>
      exact retained row boundary b suffix first data input after (cover.later after)
        (RepairedReentry.partition row boundary b suffix) seen.2.1 rfl
        ⟨stamp, h.hot, h.version, h.won, h.gen, h.majority, h.pair, h.left, h.right,
          ⟨rfl, rfl⟩, ⟨rfl, rfl⟩, rfl, rfl, h.tip, rfl, rfl, h.base, h.counted⟩
        rfl rfl rfl rfl rfl
  · rcases casesI with rfl | rfl | rfl | rfl | rfl <;> rfl
  · intro f choice
    refine inv.budget bound ?_ (by omega) (by omega)
    rcases choice with rfl | rfl
    · exact .inl rfl
    · exact .inr ⟨_, List.mem_cons_of_mem _ (List.mem_cons_of_mem _ List.mem_cons_self), rfl⟩

/-- The extra accept changes no logical row. Even the commit observation
of the sole remaining old member agrees at the two stops. -/
theorem separation (permission : Reclaim.Replacement.Handoff ⟨db,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (PublicationReentry.candidate row boundary b suffix numeric root mask base) obj) :
    let t := tip24 row boundary b suffix first data
    let a := repair t 3
    let c := repair t 4
    let ps := sent row boundary b suffix
    Steps HistoryA.hash [] t a ∧ Step HistoryA.hash [] a c ∧
    Step HistoryA.hash [] a (wipe a 2) ∧ Step HistoryA.hash [] c (wipe c 2) ∧
    history (wipe a 2) = history (wipe c 2) ∧
    (wipe a 2).cseen 3 2 = (wipe c 2).cseen 3 2 ∧
    SegmentOpenable (wipe a 2) 2 21 ∧ ¬ SegmentOpenable (wipe a 2) 2 22 ∧
    ∀ f, f = 18 ∨ f = 20 →
      ¬ DirectCut (wipe a 2) 2 18 22 ps f ∧ DirectCut (wipe c 2) 2 18 22 ps f := by
  intro t a c ps
  obtain ⟨_, _, _, _, _, loss, stops⟩ :=
    ordinary row boundary b suffix first data permission received
  obtain ⟨path, next, left, inv, _, old, past, early⟩ := stops 3 (by decide)
  obtain ⟨_, _, right, _, _, fresh, later, complete⟩ := stops 4 (by decide)
  have before := old.2.2.2.2.2.2.2.1
  have after := fresh.2.2.2.2.2.2.2.1
  refine ⟨(Steps.tail .refl loss).trans path, next (by decide), left, right,
    past.trans later.symm, before.trans after.symm, (inv.after 21).mpr (by decide),
    fun opened => (by decide : ¬ (7 ≤ 22 ∧ 22 ≤ 18+3)) ((inv.after 22).mp opened), ?_⟩
  intro f choice
  exact ⟨fun read => (by decide : (3 : Nat) ≠ 4) ((early f choice).2.1.mp read),
    (complete f choice).2.1.mpr rfl⟩

omit [DecidableEq R]

open _root_.Logkeeper.Ideal.Membership (Whole committed_survivor open_suffix no_present_quorum)
open _root_.Logkeeper.ControlPackets (report quorum)

/-- The new slot belongs to the installed roster. Neither wiped slot is reused. -/
def loseThird (t : Keeper R) (k : Nat) : Keeper R :=
  { t with gone := fun j i => if j = k ∧ i = 3 then true else t.gone j i
           now := t.now + 1 }

def standby (t : Keeper R) : Keeper R :=
  let u := loseThird t 1
  { u with created := fun j i => if j = 3 ∧ i = 3 then true else u.created j i
           now := u.now + 1 }

def destination (t : Keeper R) : Keeper R :=
  let u := standby t
  { u with fenced := fun j i => if j = 3 ∧ i = 3 then true else u.fenced j i
           now := u.now + 1 }

def copied (t : Keeper R) (n : Nat) : Keeper R :=
  let u := destination t
  { u with acc := fun j i => if j = 3 ∧ i = 3 then n else u.acc j i
           now := u.now + 1 }

def survivor (t : Keeper R) (n : Nat) := loseThird (copied t n) 2
def interrupted (t : Keeper R) := loseThird (destination t) 2

def NoMajority (u : Keeper R) : Prop :=
  ∀ A, Quorum [1,2,3] A → ¬ ∀ j ∈ [1,2,3], A j = true → u.Present j 3

private theorem lostPair {u : Keeper R} (one : u.gone 1 3 = true)
    (two : u.gone 2 3 = true) : NoMajority u := by
  intro A majority
  refine no_present_quorum (g := Successor.genesis (3 : Nat) 22 49)
    (s := u) (S := 3) ?_ majority
  have pair : Quorum [1,2,3] HistoryA.votes := by unfold Quorum; decide
  refine pair.mono fun j _ yes => ?_
  unfold HistoryA.votes at yes
  rcases of_decide_eq_true yes with rfl | rfl
  · exact one
  · exact two

/-- Only the copy is interposed between the common fence and loss of slot two.
The source is stronger than the high-water comparison in Ideal.Step.repair. -/
structure RepairFork (s t : Keeper R) (n : Nat) : Prop where
  nonempty : 22 < n
  prefixPathToTip : Steps HistoryA.hash [] (ThirdTenure.installed s 22) t
  prepare : Steps HistoryA.hash [] t (destination t)
  source : Whole (destination t) 2 3 22 n
  access : ∀ p, 22 < p → p ≤ n → SegmentOpenable (destination t) 3 p
  copy : Step HistoryA.hash [] (destination t) (copied t n)
  late : Step HistoryA.hash [] (copied t n) (survivor t n)
  early : Step HistoryA.hash [] (destination t) (interrupted t)
  good : RecoveryLoss.DurableHandoff s 22 (survivor t n)
  bad : RecoveryLoss.DurableHandoff s 22 (interrupted t)
  retained : Whole (survivor t n) 3 3 22 n
  read : ∀ p, 22 < p → p ≤ n → SegmentOpenable (survivor t n) 3 p
  missing : ∀ p, 22 < p → ¬ SegmentOpenable (interrupted t) 3 p
  sameHistory : history (survivor t n) = history (interrupted t)
  sameReports : (survivor t n).facts = (interrupted t).facts
  noVotes : NoMajority (survivor t n) ∧ NoMajority (interrupted t)

theorem repairContinuity {t : Keeper R} {n : Nat} {f : Fact Nat}
    (h : ThirdTenure.Input s 22) (later : Steps HistoryA.hash [] (ThirdTenure.installed s 22) t)
    (same : t.installed = (ThirdTenure.installed s 22).installed) (hot : t.head = .hot 3)
    (recorded : f ∈ t.facts) (writer : f.src = .writer) (seg : f.seg = 3) (pos : f.pos = n)
    (vote : f.A 2 = true) (alive : t.gone 2 3 = false) (trim : t.trimBase 2 3 ≤ 23)
    (unused : t.created 3 3 = false) (available : t.gone 3 3 = false)
    (base : t.trimBase 3 3 = 23) (empty : t.acc 3 3 = 22) (nonempty : 22 < n) :
    RepairFork s t n := by
  let g := Successor.genesis (3 : Nat) 22 49
  have hand := RecoveryLoss.durableHandoff h later same
  have gen : t.gen 3 = some g := hand.nextGen
  have member : 3 ∈ g.members := by change 3 ∈ [1,2,3]; decide
  have wipeOne : Step HistoryA.hash [] t (loseThird t 1) := .wipe _ 1 3 g gen
  have create : Step HistoryA.hash [] (loseThird t 1) (standby t) :=
    .createMember _ 3 3 g gen member available unused
  have fence : Step HistoryA.hash [] (standby t) (destination t) :=
    .fence _ 3 3 g gen member ⟨rfl, available⟩
  have prepare := ((Steps.tail .refl wipeOne).tail create).tail fence
  have path := later.trans prepare
  have reach := prepare.reachable hand.reached
  have source : Whole (destination t) 2 3 22 n :=
    (committed_survivor (s := destination t) (k := 2) (floor := 22)
      HistoryA.inj reach gen recorded writer seg pos
      (by change 2 ∈ [1,2,3]; decide) vote).mpr ⟨alive, trim⟩
  obtain ⟨x, live⟩ := ks_live_while_hot HistoryA.inj hand.reached hot
  have kept : t.dropped 3 = false := by
    cases hd : t.dropped 3 with
    | false => rfl
    | true =>
      have deleted := (reachable_kinv hand.reached).dropped_del 3 hd
      rw [live] at deleted
      cases deleted
  have copy : Step HistoryA.hash [] (destination t) (copied t n) :=
    .repair _ 3 2 3 n g gen member ⟨rfl, available⟩ rfl
      (Nat.le_trans (Nat.le_of_eq empty) (Nat.le_of_lt nonempty)) source.2.2
  have late : Step HistoryA.hash [] (copied t n) (survivor t n) := .wipe _ 2 3 g gen
  have early : Step HistoryA.hash [] (destination t) (interrupted t) := .wipe _ 2 3 g gen
  have retained : Whole (survivor t n) 3 3 22 n :=
    ⟨⟨rfl, available⟩, Nat.le_of_eq base, Nat.le_refl n⟩
  refine ⟨nonempty, later, prepare, source, open_suffix (s := destination t) (k := 2) gen kept ⟨x, live⟩
      (by change 2 ∈ [1,2,3]; decide) source, copy, late, early,
    RecoveryLoss.durableHandoff h ((path.tail copy).tail late) same,
    RecoveryLoss.durableHandoff h (path.tail early) same, retained,
    open_suffix (s := survivor t n) (k := 3) gen kept ⟨x, live⟩ member retained, ?_, rfl, rfl,
    lostPair rfl rfl, lostPair rfl rfl⟩
  rintro p lo ⟨_, _, other, header, j, hj, _, present, _, high⟩
  have eq := Option.some.inj (gen.symm.trans header)
  subst other
  change j ∈ [1,2,3] at hj
  simp at hj
  rcases hj with rfl | rfl | rfl
  · exact Bool.noConfusion (show true = false from present)
  · exact Bool.noConfusion (show true = false from present)
  · exact Nat.not_le_of_lt lo (Nat.le_trans high (Nat.le_of_eq empty))

/-- At every proper packet cut the endpoint distinguishes the histories.
A wiped source still satisfies the raw numerical bound, so it cannot
stand in for a read of the missing interval. -/
theorem RepairFork.cuts {t : Keeper R} {n start : Nat} (fork : RepairFork s t n)
    (cut : PacketCut start ps floor) (lo : 22 ≤ floor) (hi : floor < n) :
    DirectCut (survivor t n) 3 start n ps floor ∧
    ¬ DirectCut (interrupted t) 3 start n ps floor ∧
    n ≤ (interrupted t).acc 2 3 ∧
    ¬ ∃ j ∈ [1,2,3], Whole (interrupted t) j 3 floor n := by
  refine ⟨⟨cut, fun p left right => fork.read p (Nat.lt_of_le_of_lt lo left) right⟩,
    fun read => fork.missing n fork.nonempty (read.2 n hi (Nat.le_refl n)), fork.source.2.2, ?_⟩
  rintro ⟨j, member, whole⟩
  obtain ⟨kept, key, _⟩ := fork.access n fork.nonempty (Nat.le_refl n)
  exact fork.missing n fork.nonempty
    ⟨kept, key, _, fork.bad.nextGen, j, member, whole.holds n hi (Nat.le_refl n)⟩

def reported24 (s : Keeper R) (first data : R) :=
  report (report (ThirdTenure.installed s 22) 3 22 first HistoryA.votes) 3 23 data HistoryA.votes

/-- At partialState this is exactly RegisteredTrim.tip24. No repaired image,
source acceptance bound or replacement roster is an input. -/
theorem freshRepair (h : ThirdTenure.Input s 22) (first data : R) :
    RepairFork s (reported24 s first data) 24 := by
  let a := report (ThirdTenure.installed s 22) 3 22 first HistoryA.votes
  let f : Fact Nat := ⟨3, 24, HistoryA.votes, (quorum a 3 23 data).now, .writer⟩
  obtain ⟨one, ready, _⟩ := ThirdTenure.packet (ThirdTenure.initial h) first (by decide)
  obtain ⟨two, ⟨_, done24⟩, _⟩ := ThirdTenure.packet ready data (by decide)
  have available : s.gone 3 3 = false := by
    cases eq : s.gone 3 3 with
    | false => rfl
    | true =>
      obtain ⟨_, header⟩ := (reachable_inv HistoryA.inj h.reached).gone_gen 3 3 eq
      rw [h.fresh] at header
      cases header
  exact repairContinuity (f := f) h (one.trans two) rfl done24.hot List.mem_cons_self
    rfl rfl rfl rfl done24.present₂.2 (Nat.le_refl 23) rfl available rfl rfl (by decide)

end
end RTDB.System.Multi.RepeatedFaults
