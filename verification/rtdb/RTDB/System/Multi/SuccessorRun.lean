import Logkeeper.HotPublication
import Logkeeper.Ideal.SealedRead
import RTDB.System.Compose.Provenance
import RTDB.System.Multi.RecoveredA

set_option autoImplicit false

namespace RTDB.System.Multi.SuccessorRun

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type} (row : Nat → R) (boundary b : R)

/- NativeHistory.Alt.recover's hot handoff, starting at the retained birth reader's
   actual cut. No alternate root, imported offset or preselected successor log. -/
def liveGen : Genesis Nat Nat := Successor.genesis 2 6 58

def prepared := Successor.prepared (PriorWriter.fenced row) 1 2 6 58 2 2

def takeover := Successor.installed (PriorWriter.fenced row) 1 2 6 58 2 2 HistoryA.votes

theorem install_steps :
    Steps HistoryA.hash [] (PriorWriter.fenced row) (takeover row) :=
  Successor.install_steps (T := 2) 58 2 2 HistoryA.inj (PriorWriter.reached row) rfl
    (RecoveredA.recoverSix row).2.2.1 (RecoveredA.recoverSix row).2.2.2
    rfl rfl (show 2 ∉ [1] by decide)

theorem takeover_steps :
    Steps HistoryA.hash [] (HistoryA.untrimmed row 15) (takeover row) :=
  (PriorWriter.fence_steps row).trans (install_steps row)

theorem tenure :
    ∃ wf : WriterFaithfulTenure (takeover row), wf.epochOf 2 = 2 ∧
      wf.opener 2 = some 2 ∧ wf.ownerOf 2 = 2 := by
  obtain ⟨wf, _, epoch, opener, owner⟩ := Successor.takeover (T := 2) 58 2 2 HistoryA.inj
    (PriorWriter.reached row) rfl (RecoveredA.recoverSix row).2.2.1
    (RecoveredA.recoverSix row).2.2.2 rfl rfl (show 2 ∉ [1] by decide)
    (PriorWriter.wf row) 2 (PriorWriter.strict row)
  exact ⟨wf, epoch, opener, owner⟩

/-- A possible successful register readback. The CAS itself appends no record. -/
theorem opened :
    _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] (takeover row) 1 2 6 2 2 :=
  _root_.Logkeeper.HotPublication.publish (T := 2) 58 2 2 HistoryA.inj
    (PriorWriter.reached row) rfl (RecoveredA.recoverSix row).2.2.1
    (RecoveredA.recoverSix row).2.2.2 rfl rfl (show 2 ∉ [1] by decide)
    (show 1 < _root_.Logkeeper.HeadAnnex.lastVersion by decide)

theorem cuts :
    (takeover row).sealed 1 = some ⟨6, HistoryA.votes, 39⟩ ∧
    (takeover row).installed 2 = some 39 ∧ (takeover row).gen 2 = some liveGen ∧
    (takeover row).frontier = 6 ∧ (takeover row).wlen 2 = 6 ∧
    liveGen.base = (takeover row).frontier + 1 :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

private abbrev State (R : Type) := Sys Nat Nat R Nat

private structure Edge (s : State R) where
  last : State R
  step : Step HistoryA.hash [] s last

private def push (s : State R) {t : State R} (h : Step HistoryA.hash [] s t) : Edge s :=
  ⟨t, h⟩

private structure Path (s : State R) where
  write : Edge s
  first : Edge write.last
  second : Edge first.last
  report : Edge second.last

private def Path.last {s : State R} (x : Path s) := x.report.last

private theorem Path.steps {s : State R} (x : Path s) : Steps HistoryA.hash [] s x.last :=
  .tail (.tail (.tail (.tail .refl x.write.step) x.first.step) x.second.step) x.report.step

private theorem majority : Quorum liveGen.members HistoryA.votes := by
  unfold Quorum
  decide

private theorem voters {P : Nat → Prop} (one : P 1) (two : P 2) :
    ∀ k ∈ liveGen.members, HistoryA.votes k = true → P k := by
  intro k _ h
  unfold HistoryA.votes at h
  rcases of_decide_eq_true h with rfl | rfl
  · exact one
  · exact two

/-- Each singleton is written, admitted twice and then counted.
    The second singleton starts at the result of the first commit. -/
private def singleton (s : State R) (p : Nat) (r : R)
    (gen : s.gen 2 = some liveGen) (installed : s.installed 2 = some 39)
    (a : s.Present 1 2) (c : s.Present 2 2)
    (one : s.fenced 1 2 = false) (two : s.fenced 2 2 = false)
    (next : p = s.wlen 2 + 1) (first : p = s.acc 1 2 + 1) (second : p = s.acc 2 2 + 1)
    (lo : liveGen.base ≤ p) (hi : p ≤ liveGen.lastAllowed) (mono : s.wcommit 2 ≤ p) : Path s :=
  let w := push s (.write _ 2 r liveGen 39 gen installed (next ▸ hi))
  let x := push w.last (.accept _ 1 2 2 p (w.last.log 2 p) liveGen gen (by decide)
    rfl a one first (Nat.le_of_eq next) rfl)
  let y := push x.last (.accept _ 2 2 2 p (x.last.log 2 p) liveGen gen (by decide)
    rfl c two second (Nat.le_of_eq next) rfl)
  ⟨w, x, y, push y.last (.commit _ 2 p HistoryA.votes liveGen 39 gen installed majority
    (voters (P := fun k => p ≤ y.last.aacc k 2) (Nat.le_refl p) (Nat.le_refl p)) lo mono)⟩

private def firstPacket : Path (takeover row) :=
  singleton (takeover row) 7 boundary rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl rfl
    (Nat.le_refl 7) (show 7 ≤ 64 by decide) (Nat.zero_le _)

def atBoundary := (firstPacket row boundary).last

private def secondPacket : Path (atBoundary row boundary) :=
  singleton (atBoundary row boundary) 8 b rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl rfl rfl rfl
    (Nat.le_succ 7) (show 8 ≤ 64 by decide) (Nat.le_succ 7)

def written := (secondPacket row boundary b).write.last
def firstVote := (secondPacket row boundary b).first.last
def quorum := (secondPacket row boundary b).second.last
def throughB := (secondPacket row boundary b).last

theorem write_step : Step HistoryA.hash [] (atBoundary row boundary) (written row boundary b) :=
  (secondPacket row boundary b).write.step

theorem first_step : Step HistoryA.hash [] (written row boundary b) (firstVote row boundary b) :=
  (secondPacket row boundary b).first.step

theorem quorum_step : Step HistoryA.hash [] (firstVote row boundary b) (quorum row boundary b) :=
  (secondPacket row boundary b).second.step

theorem report_step : Step HistoryA.hash [] (quorum row boundary b) (throughB row boundary b) :=
  (secondPacket row boundary b).report.step

theorem boundary_steps : Steps HistoryA.hash [] (takeover row) (atBoundary row boundary) :=
  (firstPacket row boundary).steps

theorem append_steps : Steps HistoryA.hash [] (atBoundary row boundary) (throughB row boundary b) :=
  (secondPacket row boundary b).steps

theorem continuation :
    Steps HistoryA.hash [] (PriorWriter.fenced row) (throughB row boundary b) :=
  ((install_steps row).trans (boundary_steps row boundary)).trans (append_steps row boundary b)

theorem reachable : Reachable HistoryA.hash [] (throughB row boundary b) :=
  (continuation row boundary b).reachable (PriorWriter.reached row)

theorem committed : Committed (throughB row boundary b) 2 8 :=
  ⟨liveGen, rfl, HistoryA.votes, majority,
    voters (P := fun k => 8 ≤ (throughB row boundary b).aacc k 2)
      (Nat.le_refl 8) (Nat.le_refl 8)⟩

theorem ack : Acked (throughB row boundary b) 2 8 :=
  ⟨47, ⟨2,8,HistoryA.votes,47,.writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩

theorem stale {t : Sys Nat Nat R Nat} {p : Nat}
    (later : Steps HistoryA.hash [] (throughB row boundary b) t)
    (above : 6 < p) : ¬ Committed t 1 p :=
  fun h => Nat.not_le.mpr above (PriorWriter.upper ((continuation row boundary b).trans later) h)

theorem records :
    (List.range 8).map (fun i => history (throughB row boundary b) (i+1)) =
      (HistoryA.birthPage row).records ++ [boundary,b] := rfl

/-- Original seals carry the commit available at send, before their own quorum. -/
def batchBoundary : BatchSeal (List R) :=
  ⟨7, 6, (HistoryA.batch6 row).chain, boundary :: (HistoryA.batch6 row).chain,
    [boundary], (takeover row).wcommit 2⟩

def batchB : BatchSeal (List R) :=
  ⟨8, 7, (batchBoundary row boundary).chain, b :: (batchBoundary row boundary).chain,
    [b], (atBoundary row boundary).wcommit 2⟩

theorem old_run :
    PacketRun HistoryA.hash [] ((throughB row boundary b).log 1) 0 6 (HistoryA.packets row) :=
  (RecoveredA.recoverSix row).2.1

theorem live_run :
    PacketRun HistoryA.hash [] ((throughB row boundary b).log 2) 6 8
      [batchB row boundary b, batchBoundary row boundary] :=
  .append (batchB row boundary b)
    (.append (batchBoundary row boundary) .start (Nat.lt_succ_self 6) rfl rfl)
    (Nat.lt_succ_self 7) rfl rfl

def attestedB := { batchB row boundary b with commit := (throughB row boundary b).wcommit 2 }

theorem attestation :
    (batchB row boundary b).commit < 8 ∧ (attestedB row boundary b).commit = 8 ∧
    (attestedB row boundary b).WriterAttested HistoryA.hash [] (throughB row boundary b) 2 :=
  ⟨Nat.lt_succ_self 7, rfl, ⟨liveGen, rfl, Nat.le_succ 7⟩, rfl,
    .inr ⟨⟨2,8,HistoryA.votes,47,.writer⟩, List.mem_cons_self, rfl, rfl, Nat.le_refl 8⟩⟩

open Compose in
/-- Given the routed opening turn for this proposal, the append cannot have
    borrowed it from another boot, database or epoch. Register readback alone
    does not identify that turn. -/
theorem actor_origin {V : Type} {backend : Backend V} (run : Run (machine backend))
    {claimTime sendTime proposal epoch : Nat} {owner issuer : SessionId}
    {db target : DatabaseId} {guard : Writer.Guard} {digest : Core.Digest}
    (claim : emitted (run.state claimTime) (run.action claimTime) =
      [Request.mk db owner (.claim (takeover row).ver guard proposal)])
    (send : Request.mk target issuer (.append epoch 8 proposal digest) ∈
      emitted (run.state sendTime) (run.action sendTime)) :
    claimTime < sendTime ∧ target = db ∧ issuer = owner ∧ epoch = 2 := by
  obtain ⟨earlier, before, g, source⟩ := append_follows_claim run send
  have issued : Request.mk db owner (.claim (takeover row).ver guard proposal) ∈
      emitted (run.state claimTime) (run.action claimTime) := by
    rw [claim]
    exact List.mem_cons_self
  have same : earlier = claimTime := by
    rcases Nat.lt_trichotomy earlier claimTime with lt | eq | gt
    · exact False.elim (Nat.lt_irrefl _ (claim_tickets_are_fresh run lt source issued))
    · exact eq
    · exact False.elim (Nat.lt_irrefl _ (claim_tickets_are_fresh run gt issued source))
  subst earlier
  rw [claim, List.mem_singleton] at source
  cases source
  exact ⟨before, rfl, rfl, (opened row).atVersion⟩

/- The single-table schedule of RootPublication.single. The pending predecessor
   cut completes first. The next cut covers its last control, not just B.
   The caller supplies the actual control records, indexed by physical slot. -/
variable (suffix : Nat → R)

private def ninth :=
  singleton (throughB row boundary b) 9 (suffix 9) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 9 by decide) (show 9 ≤ 64 by decide) (Nat.le_succ 8)

private def tenth :=
  singleton (ninth row boundary b suffix).last 10 (suffix 10) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 10 by decide) (show 10 ≤ 64 by decide) (Nat.le_succ 9)

private def eleventh :=
  singleton (tenth row boundary b suffix).last 11 (suffix 11) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 11 by decide) (show 11 ≤ 64 by decide) (Nat.le_succ 10)

def through11 := (eleventh row boundary b suffix).last

private def twelfth :=
  singleton (through11 row boundary b suffix) 12 (suffix 12) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 12 by decide) (show 12 ≤ 64 by decide) (Nat.le_succ 11)

private def thirteenth :=
  singleton (twelfth row boundary b suffix).last 13 (suffix 13) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 13 by decide) (show 13 ≤ 64 by decide) (Nat.le_succ 12)

private def fourteenth :=
  singleton (thirteenth row boundary b suffix).last 14 (suffix 14) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 14 by decide) (show 14 ≤ 64 by decide) (Nat.le_succ 13)

private def fifteenth :=
  singleton (fourteenth row boundary b suffix).last 15 (suffix 15) rfl rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩ rfl rfl
    rfl rfl rfl (show 7 ≤ 15 by decide) (show 15 ≤ 64 by decide) (Nat.le_succ 14)

def through15 := (fifteenth row boundary b suffix).last

theorem steps11 :
    Steps HistoryA.hash [] (throughB row boundary b) (through11 row boundary b suffix) :=
  ((ninth row boundary b suffix).steps.trans (tenth row boundary b suffix).steps).trans
    (eleventh row boundary b suffix).steps

theorem steps15 :
    Steps HistoryA.hash [] (through11 row boundary b suffix) (through15 row boundary b suffix) :=
  ((twelfth row boundary b suffix).steps.trans (thirteenth row boundary b suffix).steps).trans
    ((fourteenth row boundary b suffix).steps.trans (fifteenth row boundary b suffix).steps)

theorem reachable11 : Reachable HistoryA.hash [] (through11 row boundary b suffix) :=
  (steps11 row boundary b suffix).reachable (reachable row boundary b)

theorem reachable15 : Reachable HistoryA.hash [] (through15 row boundary b suffix) :=
  (steps15 row boundary b suffix).reachable (reachable11 row boundary b suffix)

def attested11 : BatchSeal (List R) :=
  let prior := suffix 10 :: suffix 9 :: (batchB row boundary b).chain
  ⟨11, 10, prior, suffix 11 :: prior, [suffix 11], (through11 row boundary b suffix).wcommit 2⟩

theorem installed11 :
    (Evidence.committed 2 (attested11 row boundary b suffix)).Installed HistoryA.hash []
      (through11 row boundary b suffix) 11 (attested11 row boundary b suffix).chain :=
  _root_.Logkeeper.Composition.Published.writer_installed
    (batch := attested11 row boundary b suffix) (g := liveGen) (S := 2)
    HistoryA.inj (reachable11 row boundary b suffix) rfl rfl (show 7 ≤ 11 by decide)
    rfl (Nat.le_refl 11) ⟨⟨2,11,HistoryA.votes,59,.writer⟩, List.mem_cons_self, rfl, rfl, Nat.le_refl 11⟩

theorem verified11 :
    (Checkpoint.mk 11 (attested11 row boundary b suffix).chain
      (history (through11 row boundary b suffix))
      (.committed 2 (attested11 row boundary b suffix))).Verified HistoryA.hash []
        (through11 row boundary b suffix) :=
  _root_.Logkeeper.Composition.Published.verified_cut HistoryA.inj
    (reachable11 row boundary b suffix) (installed11 row boundary b suffix)

theorem publication_records :
    (List.range 15).map (fun i => history (through15 row boundary b suffix) (i+1)) =
      (HistoryA.birthPage row).records ++
        [boundary,b,suffix 9,suffix 10,suffix 11,suffix 12,suffix 13,suffix 14,suffix 15] ∧
    Acked (through15 row boundary b suffix) 2 15 :=
  ⟨rfl, 75, ⟨2,15,HistoryA.votes,75,.writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩

end
end RTDB.System.Multi.SuccessorRun
