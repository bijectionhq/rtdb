import Logkeeper.ControlPackets
import Logkeeper.RecurringPublication
import Logkeeper.HotPublication
import Logkeeper.Ideal.SealedRead
import RTDB.System.Compose.Provenance
import RTDB.System.Multi.RecoveredA
import RTDB.System.Multi.Restart

set_option autoImplicit false

namespace RTDB.System.Multi.SuccessorRun

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 500000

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

open _root_.Logkeeper.Composition (AppendOp HistoryStep HistoryRunSteps)

private abbrev PrefixAt (s : State R) := Log.Logkeeper.Prefix HistoryA.hash [] id s

private structure Extension {s : State R} (a : PrefixAt s) (t : State R) where
  result : PrefixAt t
  path : a.Extends result

private def advance {s t : State R} (a : PrefixAt s) {wf : WriterFaithfulTenure t}
    {sync : AppendOp (List R) → Nat → Option Nat}
    (step : HistoryStep HistoryA.hash [] s a.tenure a.sync t wf sync) : Extension a t :=
  let path := (HistoryRunSteps.refl _ _).tail step
  ⟨⟨wf, sync, a.rooted.extend path⟩, path⟩

private def Extension.thenDo {s t u : State R} {a : PrefixAt s}
    (x : Extension a t) (y : Extension x.result u) : Extension a u :=
  ⟨y.result, HistoryRunSteps.trans x.path y.path⟩

private def vote {s : State R} (a : PrefixAt s) (k p : Nat)
    (gen : s.gen 2 = some liveGen) (member : k ∈ liveGen.members)
    (present : s.Present k 2) (unfenced : s.fenced k 2 = false)
    (next : p = s.acc k 2 + 1) (within : p ≤ s.wlen 2) :
    Extension a { s with
      acc := fun j i => if j = k ∧ i = 2 then p else s.acc j i
      aacc := fun j i => if j = k ∧ i = 2 then p else s.aacc j i
      cseen := fun j i => if j = k ∧ i = 2 then max (s.cseen k 2) (s.wcommit 2) else s.cseen j i
      now := s.now + 1 } := by
  classical
  let op : AppendOp (List R) := ⟨2, p, chainTo HistoryA.hash [] (s.log 2) p⟩
  let times := fun o i => if o = op ∧ i = k then some s.now else a.sync o i
  exact advance a (.accept (syncTime' := times) HistoryA.inj a.rooted.syncTrace.reachable
    k 2 2 p (s.log 2 p) liveGen gen member rfl present unfenced next within rfl
    (ite_eq_left ⟨rfl,rfl⟩) (fun _ _ h => ite_eq_right h))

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
  lift : ∀ a : PrefixAt s, Extension a report.last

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

open _root_.Logkeeper.ControlPackets (Ready)

private abbrev Live (s : State R) (n : Nat) := Ready s 2 2 39 n liveGen HistoryA.votes

private theorem initial : Live (takeover row) 6 :=
  ⟨rfl, rfl, rfl, rfl, majority, fun _ _ yes => of_decide_eq_true yes,
    by decide, by decide, ⟨rfl,rfl⟩, ⟨rfl,rfl⟩, rfl, rfl, rfl, rfl, rfl,
    Nat.le_refl 7, Nat.zero_le _⟩

/-- Lift the very same four keeper transitions to the rooted sync history. -/
private def singleton {s : State R} {n : Nat} (h : Live s n) (r : R)
    (hi : n+1 ≤ liveGen.lastAllowed) : Path s :=
  let p := n+1
  let stages := h.packet HistoryA.hash [] r hi
  let w := push s stages.1
  let x := push w.last stages.2.1
  let y := push x.last stages.2.2.1
  let z := push y.last stages.2.2.2.2.2.1
  let gen := h.gen
  let counted := h.admitted r
  let next := congrArg Nat.succ h.tip.symm
  ⟨w, x, y, z, fun start => by
    let written : Extension start w.last := advance start (.other HistoryA.inj
      start.rooted.syncTrace.reachable w.step rfl (fun _ _ _ => rfl) (fun _ _ h => h)
      (fun i g h e => by change s.gen i = some g at e; rw [h] at e; cases e)
      (by
        intro i _
        change s.wlen i ≤ upd s.wlen 2 (s.wlen 2 + 1) i
        by_cases same : i = 2
        · subst i; exact Nat.le_succ _
        · simp [upd, same])
      (by
        intro i n _ bound
        apply chainTo_congr
        intro j _ hj
        change (if i = 2 ∧ j = s.wlen 2 + 1 then r else s.log i j) = _
        rw [ite_eq_right]
        rintro ⟨rfl, eq⟩
        omega)
      rfl (fun _ h => .inl h))
    let left : Extension written.result x.last :=
      vote written.result 1 p gen h.left h.present₁ h.open₁ (congrArg Nat.succ h.first.symm)
        (Nat.le_of_eq next)
    let right : Extension left.result y.last :=
      vote left.result 2 p gen h.right h.present₂ h.open₂ (congrArg Nat.succ h.second.symm)
        (Nat.le_of_eq next)
    let done : Extension right.result z.last := advance right.result (.other HistoryA.inj
      right.result.rooted.syncTrace.reachable z.step rfl (fun _ _ _ => rfl) (fun _ _ h => h)
      (fun i g h e => by change s.gen i = some g at e; change s.gen i = none at h; rw [h] at e; cases e)
      (fun _ _ => Nat.le_refl _) (fun _ _ _ _ => rfl) rfl (by
        intro f h
        rcases List.mem_cons.mp h with rfl | old
        · exact .inr ⟨rfl, liveGen, gen, counted⟩
        · exact .inl old))
    exact written.thenDo (left.thenDo (right.thenDo done))⟩

private def firstPacket : Path (takeover row) :=
  singleton (initial row) boundary (show 7 ≤ 64 by decide)

def atBoundary := (firstPacket row boundary).last

private def secondPacket : Path (atBoundary row boundary) :=
  singleton ((initial row).advance boundary) b (show 8 ≤ 64 by decide)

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

private theorem readyB : Live (throughB row boundary b) 8 :=
  ((initial row).advance boundary).advance b

/-- Index by the physical tip. Below eight the subtraction saturates.
Only the bounded interval is used for the publication schedule. -/
def controlState (n : Nat) : Sys Nat Nat R Nat :=
  _root_.Logkeeper.ControlPackets.run (throughB row boundary b) 2 8 HistoryA.votes suffix (n-8)

theorem readyAt (n : Nat) (lo : 8 ≤ n) :
    Ready (controlState row boundary b suffix n) 2 2 39 n liveGen HistoryA.votes := by
  have h := (readyB row boundary b).repeatReady suffix (n-8)
  rw [Nat.add_sub_of_le lo] at h
  exact h

theorem nextState (n : Nat) (lo : 8 ≤ n) :
    controlState row boundary b suffix (n+1) =
      _root_.Logkeeper.ControlPackets.report (controlState row boundary b suffix n)
        2 n (suffix (n+1)) HistoryA.votes := by
  unfold controlState
  rw [show n+1-8 = (n-8)+1 by omega, _root_.Logkeeper.ControlPackets.run,
    Nat.add_sub_of_le lo]

theorem control_length (n : Nat) (lo : 8 ≤ n) (_hi : n ≤ 15) :
    (controlState row boundary b suffix n).wlen 2 = n :=
  (readyAt row boundary b suffix n lo).tip

theorem control_prefix (n : Nat) (hi : n ≤ 15) :
    Steps HistoryA.hash [] (throughB row boundary b) (controlState row boundary b suffix n) :=
  (readyB row boundary b).steps HistoryA.hash [] suffix (n-8) (show 8+(n-8) ≤ 64 by omega)

/-- Stopping after both acceptances leaves no writer fact at the new slot. -/
theorem control_edges (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14) :
    ∃ w v q, Step HistoryA.hash [] (controlState row boundary b suffix n) w ∧
      Step HistoryA.hash [] w v ∧ Step HistoryA.hash [] v q ∧
      Step HistoryA.hash [] q (controlState row boundary b suffix (n+1)) ∧
      w.log 2 (n+1) = suffix (n+1) ∧ Committed q 2 (n+1) ∧ ¬ Acked q 2 (n+1) := by
  rw [nextState row boundary b suffix n lo]
  have h := readyAt row boundary b suffix n lo
  have reach := (control_prefix row boundary b suffix n (by omega)).reachable (reachable row boundary b)
  obtain ⟨w,a,c,committed,_,z,_⟩ :=
    h.packet HistoryA.hash [] (suffix (n+1)) (show n+1 ≤ 64 by omega)
  exact ⟨_,_,_,w,a,c,z,h.slot _,committed,h.unreported HistoryA.inj reach _⟩

/-- The selected opening has a successful local readback. A later
withdrawal or a different observation needs a new seat judgment. -/
private theorem localSeat :
    ∃ (core : _root_.Logkeeper.WriterLifecycle.Core (Nat × Nat))
      (seen : _root_.Logkeeper.HeadAnnex.Record Nat),
      _root_.Logkeeper.HotPublication.lease 2 core seen = some ((2,2),2) ∧
      (takeover row).ver = 2 := by
  obtain ⟨prior,sent,core,_,version,put,_,held⟩ := (opened row).seated
  have same : sent.version = 2 := by
    exact (_root_.Logkeeper.HeadAnnex.seal_carries_annex_of_matched_tag prior prior 2
      (prior.record.nonce + 1) true none (fun _ => rfl) put).2.trans version
  rw [same] at held
  exact ⟨core,sent,held,rfl⟩

theorem control_report (n : Nat) (lo : 8 ≤ n) (room : n + 1 ≤ liveGen.lastAllowed) :
    let s := controlState row boundary b suffix n
    let t := controlState row boundary b suffix (n+1)
    Steps HistoryA.hash [] s t ∧ t.head = .hot 2 ∧ t.ver = 2 ∧ t.installed 2 = some 39 ∧
    Committed t 2 (n+1) ∧ Acked t 2 (n+1) ∧ t.log 2 (n+1) = suffix (n+1) ∧
    history t (n+1) = suffix (n+1) := by
  dsimp only
  rw [nextState row boundary b suffix n lo]
  have h := readyAt row boundary b suffix n lo
  let r := suffix (n+1)
  obtain ⟨core,seen,held,_⟩ := localSeat row
  obtain ⟨_,_,_,_,_,path,ack⟩ := h.issue HistoryA.hash [] r room
    core seen (2,2) 2 held held
    (_root_.Logkeeper.ControlPackets.seal HistoryA.hash [] (controlState row boundary b suffix n) 2 n r) rfl
  have done := h.advance r
  refine ⟨path, done.hot, done.version, done.won,
    ⟨liveGen, done.gen, HistoryA.votes, majority, h.admitted r⟩,
    ⟨_,ack⟩, h.slot r, ?_⟩
  unfold history
  rw [done.hot]
  exact h.slot r

theorem control_step (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14) :
    let s := controlState row boundary b suffix n
    let t := controlState row boundary b suffix (n+1)
    Steps HistoryA.hash [] s t ∧ t.head = .hot 2 ∧ t.ver = 2 ∧ t.installed 2 = some 39 ∧
    Committed t 2 (n+1) ∧ Acked t 2 (n+1) ∧ t.log 2 (n+1) = suffix (n+1) ∧
    history t (n+1) = suffix (n+1) :=
  control_report row boundary b suffix n lo (show n+1 ≤ 64 by omega)

def through11 := controlState row boundary b suffix 11
def through15 := controlState row boundary b suffix 15

theorem steps11 :
    Steps HistoryA.hash [] (throughB row boundary b) (through11 row boundary b suffix) :=
  control_prefix row boundary b suffix 11 (by decide)

theorem steps15 :
    Steps HistoryA.hash [] (through11 row boundary b suffix) (through15 row boundary b suffix) :=
  (readyAt row boundary b suffix 11 (by decide)).steps HistoryA.hash [] suffix 4 (by decide)

theorem publication_packets :
    PacketRun HistoryA.hash [] ((through15 row boundary b suffix).log 2) 6 15
      (_root_.Logkeeper.ControlPackets.packets HistoryA.hash [] (throughB row boundary b)
        2 8 HistoryA.votes suffix [batchB row boundary b, batchBoundary row boundary] 7) :=
  (readyB row boundary b).partition (live_run row boundary b) suffix 7

theorem stale_control (n : Nat) (hi : n ≤ 15) {t : Sys Nat Nat R Nat} {p : Nat}
    (later : Steps HistoryA.hash [] (controlState row boundary b suffix n) t)
    (above : 6 < p) : ¬ Committed t 1 p :=
  stale row boundary b ((control_prefix row boundary b suffix n hi).trans later) above

/-- The first lane has admitted the packet. Any majority still needs
one of the two unchanged members, whose old log stops at n. -/
theorem first_only (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 64) :
    let s := controlState row boundary b suffix n
    let w := _root_.Logkeeper.ControlPackets.write s 2 (suffix (n+1))
    let a := _root_.Logkeeper.ControlPackets.accept w 2 1 (n+1)
    w.aacc = s.aacc ∧ a.aacc 1 2 = n+1 ∧ ¬ Committed a 2 (n+1) := by
  intro s w a
  refine ⟨rfl, rfl, ?_⟩
  rintro ⟨g, gen, A, votes, counted⟩
  have h := readyAt row boundary b suffix n lo
  have same : g = liveGen := Option.some.inj (gen.symm.trans h.gen)
  subst g
  have others : Quorum liveGen.members (fun k => decide (k ≠ 1)) := by
    unfold Quorum
    decide
  obtain ⟨k, member, yes, different⟩ := quorum_intersect votes others
  have ne : k ≠ 1 := of_decide_eq_true different
  have old : a.aacc k 2 = s.aacc k 2 := by
    simp [a, w, _root_.Logkeeper.ControlPackets.accept, _root_.Logkeeper.ControlPackets.write, ne]
  have reach := ((readyB row boundary b).steps HistoryA.hash [] suffix (n-8)
    (show 8+(n-8) ≤ 64 by omega)).reachable (reachable row boundary b)
  have bounds := (reachable_inv HistoryA.inj reach).acc_bounds 2 liveGen k h.gen
  have late := counted k member yes
  rw [old] at late
  exact Nat.not_succ_le_self n (Nat.le_trans late
    (Nat.le_trans bounds.2.1 (Nat.le_trans bounds.2.2.1 (Nat.le_of_eq h.tip))))

/-- A competing dispatch can produce the same voter fact. Its byte
attribution fails even with the same predecessor and event time. -/
theorem wrong_control (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14)
    (other : R) (different : suffix (n+1) ≠ other) :
    let s := controlState row boundary b suffix n
    let t := controlState row boundary b suffix (n+1)
    ∃ u, Steps HistoryA.hash [] s u ∧ u.facts = t.facts ∧
      Acked u 2 (n+1) ∧ u.log 2 (n+1) ≠ t.log 2 (n+1) := by
  dsimp only
  rw [nextState row boundary b suffix n lo]
  have h := readyAt row boundary b suffix n lo
  obtain ⟨facts, mismatch⟩ := h.substitution different
  obtain ⟨w,a,c,_,_,z,_,ack⟩ := h.packet HistoryA.hash [] other (show n+1 ≤ 64 by omega)
  exact ⟨_, .tail (.tail (.tail (.tail .refl w) a) c) z, facts.symm, ⟨_,ack⟩, mismatch.symm⟩

theorem reachable11 : Reachable HistoryA.hash [] (through11 row boundary b suffix) :=
  (steps11 row boundary b suffix).reachable (reachable row boundary b)

theorem reachable15 : Reachable HistoryA.hash [] (through15 row boundary b suffix) :=
  (steps15 row boundary b suffix).reachable (reachable11 row boundary b suffix)

def attested11 : BatchSeal (List R) :=
  _root_.Logkeeper.RecurringPublication.attested HistoryA.hash []
    (controlState row boundary b suffix 10) 2 10 (suffix 11) HistoryA.votes

theorem installed11 :
    (Evidence.committed 2 (attested11 row boundary b suffix)).Installed HistoryA.hash []
      (through11 row boundary b suffix) 11 (attested11 row boundary b suffix).chain :=
  (_root_.Logkeeper.RecurringPublication.attest HistoryA.inj
    ((control_prefix row boundary b suffix 10 (by decide)).reachable (reachable row boundary b))
    (readyAt row boundary b suffix 10 (by decide)) (suffix 11) (by decide)).2.2.2.2.2

theorem verified11 :
    (Checkpoint.mk 11 (attested11 row boundary b suffix).chain
      (history (through11 row boundary b suffix))
      (.committed 2 (attested11 row boundary b suffix))).Verified HistoryA.hash []
        (through11 row boundary b suffix) := by
  letI : DecidableEq (List R) := fun a b => Classical.propDecidable (a = b)
  exact _root_.Logkeeper.Composition.Published.verified_cut HistoryA.inj
    (reachable11 row boundary b suffix) (installed11 row boundary b suffix)

theorem publication_records :
    (List.range 15).map (fun i => history (through15 row boundary b suffix) (i+1)) =
      (HistoryA.birthPage row).records ++
        [boundary,b,suffix 9,suffix 10,suffix 11,suffix 12,suffix 13,suffix 14,suffix 15] ∧
    Acked (through15 row boundary b suffix) 2 15 :=
  ⟨rfl, 75, ⟨2,15,HistoryA.votes,75,.writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩

/- Keep the same sync map through preparation. Only the two actual accept
   events of each packet may write the corresponding operation tickets. -/
private def quiet {s t : State R} (a : PrefixAt s) (step : Step HistoryA.hash [] s t)
    (inst : t.installed = s.installed) (acc : t.aacc = s.aacc) (gen : t.gen = s.gen)
    (len : t.wlen = s.wlen) (log : t.log = s.log)
    (tick : t.now = s.now + 1) (facts : t.facts = s.facts) : Extension a t :=
  advance a (.other HistoryA.inj a.rooted.syncTrace.reachable step inst
    (fun _ _ _ => by rw [acc]) (fun _ _ h => by rw [gen]; exact h)
    (fun _ _ h e => by rw [gen, h] at e; cases e)
    (fun _ _ => by rw [len]; exact Nat.le_refl _) (fun _ _ _ _ => by rw [log]) tick
    (fun _ h => .inl (by rw [facts] at h; exact h)))

private def handoff : Extension (PriorWriter.fencedPrefix row) (takeover row) := by
  let start := PriorWriter.fencedPrefix row
  let s := PriorWriter.fenced row
  let key := quiet start (.createKey _ 2 2 (some 1) rfl (show 2 ∉ [1] by decide))
    rfl rfl rfl rfl rfl rfl rfl
  let declare := advance key.result (.other HistoryA.inj key.result.rooted.syncTrace.reachable
    (.genesis _ 2 liveGen (fun i => if i ≤ 6 then s.log 1 i else s.log 2 i) rfl (by decide)) rfl
    (by
      intro k i old
      by_cases eq : i = 2
      · subst i; exact False.elim (old rfl)
      · change (if i = 2 then 6 else s.aacc k i) = s.aacc k i
        simp [eq])
    (by
      intro i g old
      change s.gen i = some g at old
      change upd s.gen 2 (some liveGen) i = some g
      by_cases eq : i = 2
      · subst i; change none = some g at old; cases old
      · simpa [upd, eq] using old)
    (by
      intro i g absent new
      change s.gen i = none at absent
      change upd s.gen 2 (some liveGen) i = some g at new
      by_cases eq : i = 2
      · subst i
        have same : liveGen = g := Option.some.inj new
        subst g
        exact ⟨by decide, fun _ => rfl⟩
      · simp [upd, eq, absent] at new)
    (by
      intro i old
      by_cases eq : i = 2
      · subst i; exact False.elim (old rfl)
      · change s.wlen i ≤ upd s.wlen 2 6 i
        simp [upd, eq])
    (by
      intro i n old _
      by_cases eq : i = 2
      · subst i; exact False.elim (old rfl)
      · change chainTo HistoryA.hash [] (upd s.log 2
          (fun j => if j ≤ 6 then s.log 1 j else s.log 2 j) i) n = chainTo HistoryA.hash [] (s.log i) n
        simp [upd, eq])
    rfl (fun _ h => .inl h))
  let one := quiet declare.result (.createMember _ 1 2 liveGen rfl (by decide) rfl rfl)
    rfl rfl rfl rfl rfl rfl rfl
  let two := quiet one.result (.createMember _ 2 2 liveGen rfl (by decide) rfl rfl)
    rfl rfl rfl rfl rfl rfl rfl
  have inputs := Successor.seal_inputs (T := 2) 58 2 2 HistoryA.inj
    (PriorWriter.reached row) (RecoveredA.recoverSix row).2.2.1 (RecoveredA.recoverSix row).2.2.2 rfl
  let win : Extension two.result (takeover row) := advance two.result
    (.newEpochSeal HistoryA.inj two.result.rooted.syncTrace.reachable 1 HistoryA.votes 6 2 0 2
      liveGen rfl inputs.2.1 inputs.2.2.1 inputs.2.2.2.1 inputs.2.2.2.2 rfl rfl (PriorWriter.strict row))
  exact key.thenDo (declare.thenDo (one.thenDo (two.thenDo win)))

private def boundaryHistory := (firstPacket row boundary).lift (handoff row).result
private def dataHistory := (secondPacket row boundary b).lift (boundaryHistory row boundary).result

private def extendPackets {s : State R} {n : Nat} (h : Live s n) (rows : Nat → R)
    (a : PrefixAt s) : (i : Nat) → n+i ≤ liveGen.lastAllowed →
    Extension a (_root_.Logkeeper.ControlPackets.run s 2 n HistoryA.votes rows i)
  | 0, _ => ⟨a, HistoryRunSteps.refl _ _⟩
  | i+1, room =>
    let before := extendPackets h rows a i (Nat.le_of_succ_le room)
    let packet := singleton (h.repeatReady rows i) (rows (n+i+1)) room
    before.thenDo (packet.lift before.result)

private def cutHistory :=
  extendPackets (readyB row boundary b) suffix (dataHistory row boundary b).result 3 (by decide)

private def publishedHistory :=
  extendPackets (readyAt row boundary b suffix 11 (by decide)) suffix
    (cutHistory row boundary b suffix).result 4 (by decide)

/-- Indices count observation blocks, independently of keeper ticks and log positions. -/
def states : Nat → Sys Nat Nat R Nat
  | 0 => HistoryA.untrimmed row 15
  | 1 => PriorWriter.fenced row
  | 2 => takeover row
  | 3 => atBoundary row boundary
  | 4 => throughB row boundary b
  | 5 => through11 row boundary b suffix
  | _ + 6 => through15 row boundary b suffix

private def prefixes : (i : Nat) → PrefixAt (states row boundary b suffix i)
  | 0 => (HistoryA.untrimmedLine row).prefixAt 15
  | 1 => PriorWriter.fencedPrefix row
  | 2 => (handoff row).result
  | 3 => (boundaryHistory row boundary).result
  | 4 => (dataHistory row boundary b).result
  | 5 => (cutHistory row boundary b suffix).result
  | _ + 6 => (publishedHistory row boundary b suffix).result

def line : Log.Logkeeper.Timeline HistoryA.hash [] id (states row boundary b suffix) where
  prefixAt := prefixes row boundary b suffix
  adjacent
    | 0 => PriorWriter.history_steps row
    | 1 => (handoff row).path
    | 2 => (boundaryHistory row boundary).path
    | 3 => (dataHistory row boundary b).path
    | 4 => (cutHistory row boundary b suffix).path
    | 5 => (publishedHistory row boundary b suffix).path
    | _ + 6 => HistoryRunSteps.refl _ _

private def rewriteHistory :
    Extension ((line row boundary b suffix).prefixAt 6) (controlState row boundary b suffix 18) :=
  extendPackets (readyAt row boundary b suffix 15 (by decide)) suffix
    ((line row boundary b suffix).prefixAt 6) 3 (by decide)

private def headHistory :
    Extension (rewriteHistory row boundary b suffix).result (controlState row boundary b suffix 20) :=
  extendPackets (readyAt row boundary b suffix 18 (by decide)) suffix
    (rewriteHistory row boundary b suffix).result 2 (by decide)

/-- Extending a timeline reuses the actual prefixes. Abstracting over the
old line keeps its hidden sync traces out of the endpoint equalities. -/
private def continued (base : Nat → State R) (rewrite head : State R) : Nat → State R
  | 0 => base 0
  | 1 => base 1
  | 2 => base 2
  | 3 => base 3
  | 4 => base 4
  | 5 => base 5
  | 6 => base 6
  | 7 => rewrite
  | _ + 8 => head

section Continuation

variable {base : Nat → State R} {rewrite head : State R}
    (prior : Log.Logkeeper.Timeline HistoryA.hash [] id base)
    (first : Extension (prior.prefixAt 6) rewrite)
    (second : Extension first.result head)

private def sealPrefixes (i : Nat) : PrefixAt (continued base rewrite head i) :=
  match i with
  | 0 => prior.prefixAt 0
  | 1 => prior.prefixAt 1
  | 2 => prior.prefixAt 2
  | 3 => prior.prefixAt 3
  | 4 => prior.prefixAt 4
  | 5 => prior.prefixAt 5
  | 6 => prior.prefixAt 6
  | 7 => first.result
  | _ + 8 => second.result

private def continueLine :
    Log.Logkeeper.Timeline HistoryA.hash [] id (continued base rewrite head) where
  prefixAt := sealPrefixes prior first second
  adjacent
    | 0 => prior.adjacent 0
    | 1 => prior.adjacent 1
    | 2 => prior.adjacent 2
    | 3 => prior.adjacent 3
    | 4 => prior.adjacent 4
    | 5 => prior.adjacent 5
    | 6 => first.path
    | 7 => second.path
    | _ + 8 => HistoryRunSteps.refl _ _

end Continuation

/-- Continue the same observations through the intervening reports and
rewrite, then observe the head publication and cover separately. -/
def sealStates := continued (states row boundary b suffix)
  (controlState row boundary b suffix 18) (controlState row boundary b suffix 20)

def sealLine : Log.Logkeeper.Timeline HistoryA.hash [] id (sealStates row boundary b suffix) :=
  continueLine (line row boundary b suffix)
    (rewriteHistory row boundary b suffix) (headHistory row boundary b suffix)

/- Transfer every page along agreeing observations. This keeps the page's
   decoded records independent of the later states of either timeline. -/
private theorem transferPage {W B D X : Type} {H : ChainHash D B} {d0 : D}
    {s t : _root_.Logkeeper.Ideal.Sys Nat W B X} (same : s = t)
    (page : Log.Logkeeper.VerifiedPage H d0 s) :
    ∃ moved : Log.Logkeeper.VerifiedPage H d0 t,
      moved.after = page.after ∧ moved.records = page.records := by
  subst t
  exact ⟨page, rfl, rfl⟩

open RecoveredImage in
private theorem transferRun {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
    {states other : Nat → _root_.Logkeeper.Ideal.Sys Nat W B X}
    {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
    {i n : Nat} {xs : List (Chunk V A)} (run : Run line src i n xs)
    (toLine : Log.Logkeeper.Timeline H d0 key other)
    (same : ∀ j ≤ i, states j = other j) : Run toLine src i n xs := by
  induction run with
  | birth => exact .birth
  | @next _ _ j _ _ _ prior page ih =>
    cases page with
    | checked response later read decoded legal =>
      have prev := ih (fun h le => same h (Nat.le_trans le later))
      obtain ⟨moved, after, records⟩ := transferPage (same j (Nat.le_refl _)) response
      rw [← after] at prev
      rw [← after, ← records] at read ⊢
      exact .next prev (.checked (line := toLine) moved later read decoded legal)

theorem atPublication {V A : Type} {src : RecoveredImage.Source R V A}
    {i n : Nat} {xs : List (RecoveredImage.Chunk V A)}
    (run : RecoveredImage.Run (line row boundary b suffix) src i n xs) (early : i ≤ 6) :
    RecoveredImage.Run (sealLine row boundary b suffix) src i n xs := by
  apply transferRun run (sealLine row boundary b suffix)
  intro j before
  have casesAt : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 := by omega
  rcases casesAt with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> rfl

theorem terminal
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel (List R)))
    (guardAt : Nat → Option Writer.Guard) :
    let timeline := line row boundary b suffix
    let start := (timeline.prefixAt 2).terminal HistoryA.inj route guardAt
    let data := (timeline.prefixAt 4).terminal HistoryA.inj route guardAt
    start.claimed ⟨2,2,6⟩ ∧ data.effective 2 2 8 ∧ data.acknowledged 2 2 8 := by
  intro timeline start data
  obtain ⟨⟨owner,epoch,cover⟩, claim, same⟩ :=
    RecoveredImage.hot_claim timeline HistoryA.inj (stop := 2) (current := 2) rfl route guardAt
  change epoch = 2 at same
  subst epoch
  have current := claim
  obtain ⟨i,g,opener,owns,gen,base⟩ := claim
  change some 2 = some i at opener
  have eq := Option.some.inj opener
  subst i
  change some liveGen = some g at gen
  have eq := Option.some.inj gen
  subst g
  change 2 = owner at owns
  change cover = 6 at base
  subst owner
  subst cover
  exact ⟨current,
    ⟨2,39,liveGen,rfl,rfl,rfl,rfl,Nat.le_succ 7,committed row boundary b⟩,
    ⟨2,39,liveGen,rfl,rfl,rfl,rfl,Nat.le_succ 7,ack row boundary b⟩⟩

/-- The route can be fixed from the predecessor and the proposed payload,
    before either acceptance. It is independent of every publication control. -/
def expectation : _root_.Logkeeper.Composition.AppendExpectationModel (List R) :=
  let prior := (batchBoundary row boundary).chain
  ⟨2, 8, 8, [b], some (prior, b :: prior), none⟩

theorem routed
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel (List R)))
    (guardAt : Nat → Option Writer.Guard) (call : Nat) :
    let data := ((line row boundary b suffix).prefixAt 4).terminal HistoryA.inj route guardAt
    (route call = some (expectation row boundary b) → data.appended ⟨call,2,2,8⟩ 8) ∧
    (route call = none → ¬ data.appended ⟨call,2,2,8⟩ 8) := by
  intro data
  constructor
  · intro sent
    exact ⟨expectation row boundary b, sent, rfl, Nat.le_refl 8, Nat.le_refl 8,
      39,liveGen,rfl,rfl,rfl,rfl,Nat.le_succ 7,committed row boundary b⟩
  · rintro absent ⟨e, sent, _⟩
    change route call = some e at sent
    rw [absent] at sent
    cases sent

open _root_.Logkeeper.Composition (OperationAckBinding)

/-- The synchronized extension from the observed data packet, stopped
immediately after the selected report. -/
def controlPrefix (n : Nat) (hi : n ≤ 14) :
    Log.Logkeeper.Prefix HistoryA.hash [] id (controlState row boundary b suffix (n+1)) :=
  (extendPackets (readyB row boundary b) suffix (dataHistory row boundary b).result
    (n+1-8) (show 8+(n+1-8) ≤ 64 by omega)).result

def controlOp (n : Nat) : AppendOp (List R) :=
  let sent := _root_.Logkeeper.ControlPackets.seal HistoryA.hash []
    (controlState row boundary b suffix n) 2 n (suffix (n+1))
  ⟨2,n+1,sent.chain⟩

/-- Count the actual writer fact after the two admissions. The operation
digest is fixed at send and the sync map is extended from the same boot. -/
def controlAck (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14) :
    OperationAckBinding HistoryA.hash [] (controlState row boundary b suffix (n+1))
      (controlPrefix row boundary b suffix n hi).tenure (controlOp row boundary b suffix n)
      (controlPrefix row boundary b suffix n hi).sync Int.ofNat
      ⟨2,n+1,HistoryA.votes,(controlState row boundary b suffix n).now + 3,.writer⟩ where
  trace := (controlPrefix row boundary b suffix n hi).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  gen := liveGen
  hasGen := (readyAt row boundary b suffix (n+1) (by omega)).gen
  inRange := (readyAt row boundary b suffix n lo).base
  digestMatches := by
    rw [nextState row boundary b suffix n lo]
    exact ((readyAt row boundary b suffix n lo).sealedPacket HistoryA.hash [] (suffix (n+1))).2.2
  factRecorded := by
    rw [nextState row boundary b suffix n lo]
    exact List.mem_cons_self
  factWriter := rfl
  factSeg := rfl
  factCovers := Nat.le_refl _
  tenure := 2
  tenureMatches := by
    let extension := extendPackets (readyB row boundary b) suffix (dataHistory row boundary b).result
      (n+1-8) (show 8+(n+1-8) ≤ 64 by omega)
    exact ((HistoryRunSteps.tenureExtends extension.path).keepsEpoch 2 39 rfl).symm

/-- The sync bound uses ideal event ticks. A rival with the same fact
must also supply the operation digest to pass this readback. -/
theorem control_durability (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14) :
    let op := controlOp row boundary b suffix n
    let binding := controlAck row boundary b suffix n lo hi
    _root_.Logkeeper.DurableTime.Acknowledged liveGen.members (binding.opSyncedAt op)
      2 HistoryA.votes (Int.ofNat ((controlState row boundary b suffix n).now + 3)) ∧
    ∀ candidate : Nat → R, chainTo HistoryA.hash [] candidate (n+1) = op.chainDigest →
      candidate (n+1) = suffix (n+1) := by
  intro op binding
  refine ⟨?_, ?_⟩
  · have ack := binding.acknowledged HistoryA.inj
    rw [show binding.gen = liveGen from rfl, show liveGen.members.length / 2 + 1 = 2 by decide] at ack
    exact ack
  intro candidate digest
  have same := binding.content_unique HistoryA.inj (r := candidate) digest
    (HistoryA.compared _ _ _ _)
  obtain ⟨_,_,_,_,_,_,slot,_⟩ := control_step row boundary b suffix n lo hi
  exact (same (n+1) (Nat.succ_pos _) (Nat.le_refl _)).trans slot

/-- Use the untrimmed writer fact at 29, not the later fact of the trimmed run. -/
def predecessorAck :
    OperationAckBinding HistoryA.hash [] (HistoryA.untrimmed row 15)
      ((line row boundary b suffix).prefixAt 0).tenure ⟨1,6,(HistoryA.batch6 row).chain⟩
      ((line row boundary b suffix).prefixAt 0).sync Int.ofNat HistoryA.retainedFact where
  trace := ((line row boundary b suffix).prefixAt 0).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  gen := HistoryA.genesis
  hasGen := rfl
  inRange := show 1 ≤ 6 by decide
  digestMatches := rfl
  factRecorded := List.mem_cons_self
  factWriter := rfl
  factSeg := rfl
  factCovers := Nat.le_refl 6
  tenure := 1
  tenureMatches := rfl

theorem prior_not_reissued
    (route : Nat → Option (_root_.Logkeeper.Composition.AppendExpectationModel (List R)))
    (guardAt : Nat → Option Writer.Guard) :
    ¬ (((line row boundary b suffix).prefixAt 4).terminal HistoryA.inj route guardAt).effective 2 2 6 :=
  ((line row boundary b suffix).ack_before_successor HistoryA.inj (show 0 ≤ 4 by decide)
    (predecessorAck row boundary b suffix) route guardAt (Nat.lt_succ_self 1)
    (terminal row boundary b suffix route guardAt).2.1).2.2

def dataAck :
    OperationAckBinding HistoryA.hash [] (throughB row boundary b)
      ((line row boundary b suffix).prefixAt 4).tenure ⟨2,8,(batchB row boundary b).chain⟩
      ((line row boundary b suffix).prefixAt 4).sync Int.ofNat ⟨2,8,HistoryA.votes,47,.writer⟩ where
  trace := ((line row boundary b suffix).prefixAt 4).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  gen := liveGen
  hasGen := rfl
  inRange := Nat.le_succ 7
  digestMatches := rfl
  factRecorded := List.mem_cons_self
  factWriter := rfl
  factSeg := rfl
  factCovers := Nat.le_refl 8
  tenure := 2
  tenureMatches := rfl

theorem survives {t : Sys Nat Nat R Nat}
    (later : Steps HistoryA.hash [] (through15 row boundary b suffix) t)
    (kept : t.lost 2 = none)
    (few : t.erased 2 = false → ¬ Quorum liveGen.members (fun k => t.gone k 2)) :
    history t 8 = b ∧
      ((SegmentOpenable t 2 8 ∧ OpenableReadable t 2 8) ∨ CheckpointCovers HistoryA.hash [] t 8) :=
  Log.Logkeeper.acknowledged_range_readable HistoryA.inj (dataAck row boundary b suffix)
    (sent := history (throughB row boundary b)) rfl (HistoryA.compared _ _ _ _)
    (((steps11 row boundary b suffix).trans (steps15 row boundary b suffix)).trans later)
    kept few (Nat.le_succ 7) (Nat.le_refl 8)

theorem committed15 : Committed (through15 row boundary b suffix) 2 15 :=
  (controlAck row boundary b suffix 14 (by decide) (by decide)).committed HistoryA.inj

/-- The page lists only the actual new rows. Prior digests and extensions
    witness their positions and never become arguments to the decoder. -/
def page11 : Log.Logkeeper.VerifiedPage HistoryA.hash [] (through11 row boundary b suffix) where
  checkpoint := ⟨11, (attested11 row boundary b suffix).chain, history (through11 row boundary b suffix),
    .committed 2 (attested11 row boundary b suffix)⟩
  verified := verified11 row boundary b suffix
  after := 6
  records := [boundary,b,suffix 9,suffix 10,suffix 11]
  available := Nat.le_refl 11
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 5 at hi
    let log := history (through11 row boundary b suffix)
    refine ⟨chainTo HistoryA.hash [] log (6+i), log, ⟨trivial, fun _ _ => trivial⟩, ?_⟩
    have slots : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 := by omega
    rcases slots with rfl | rfl | rfl | rfl | rfl <;> rfl

def attested15 : BatchSeal (List R) :=
  let original := _root_.Logkeeper.ControlPackets.seal HistoryA.hash []
    (controlState row boundary b suffix 14) 2 14 (suffix 15)
  { original with commit := (through15 row boundary b suffix).wcommit 2 }

def page15 : Log.Logkeeper.VerifiedPage HistoryA.hash [] (through15 row boundary b suffix) where
  checkpoint := ⟨15, (attested15 row boundary b suffix).chain, history (through15 row boundary b suffix),
    .committed 2 (attested15 row boundary b suffix)⟩
  verified := by
    letI : DecidableEq (List R) := fun a b => Classical.propDecidable (a = b)
    exact _root_.Logkeeper.Composition.Published.verified_cut HistoryA.inj
      (reachable15 row boundary b suffix)
      (_root_.Logkeeper.Composition.Published.writer_installed
        (batch := attested15 row boundary b suffix) (g := liveGen) (S := 2)
        HistoryA.inj (reachable15 row boundary b suffix) rfl rfl (show 7 ≤ 15 by decide)
        rfl (Nat.le_refl 15) ⟨⟨2,15,HistoryA.votes,75,.writer⟩, List.mem_cons_self, rfl, rfl, Nat.le_refl 15⟩)
  after := 11
  records := [suffix 12,suffix 13,suffix 14,suffix 15]
  available := Nat.le_refl 15
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 4 at hi
    let log := history (through15 row boundary b suffix)
    refine ⟨chainTo HistoryA.hash [] log (11+i), log, ⟨trivial, fun _ _ => trivial⟩, ?_⟩
    have slots : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 := by omega
    rcases slots with rfl | rfl | rfl | rfl <;> rfl

open RecoveredImage (Source Chunk events)

/-- Re-entry at the real cut requires a physical decode including controls.
    The authorization and application projection alone cannot supply it. -/
theorem decoded_cut {V A : Type} (src : Source R V A)
    {a c : Chunk V A} {fs gs : List (Core.Framed V)}
    (first : pageFrames src.basis src.openFrame 0 (HistoryA.birthPage row).records = some fs)
    (decodeA : fs.mapM (src.codec.read src.basis) = some a)
    (legalA : Record.Valid src.producer (Core.Resolve.Retained.project []) a)
    (next : pageFrames src.basis src.openFrame 6 (page11 row boundary b suffix).records = some gs)
    (decodeB : gs.mapM (src.codec.read src.basis) = some c)
    (legalB : Record.Valid src.producer (Core.Resolve.Retained.project (events [a])) c) :
    RecoveredImage.Run (line row boundary b suffix) src 5 11 [a,c] := by
  have base : RecoveredImage.Run (line row boundary b suffix) src 0 6 [a] :=
    .next (chunk := a) .birth
      (.checked (line := line row boundary b suffix) (xs := []) (j := 0)
        (HistoryA.birthPage row) (Nat.le_refl 0) first decodeA legalA)
  exact .next (chunk := c) base
    (.checked (line := line row boundary b suffix) (j := 5)
      (page11 row boundary b suffix) (Nat.zero_le 5) next decodeB legalB)

theorem decoded_run {V A : Type} (src : Source R V A)
    {a c d : Chunk V A} {hs : List (Core.Framed V)}
    (cut : RecoveredImage.Run (line row boundary b suffix) src 5 11 [a,c])
    (tail : pageFrames src.basis src.openFrame 11 (page15 row boundary b suffix).records = some hs)
    (decodeTail : hs.mapM (src.codec.read src.basis) = some d)
    (legalTail : Record.Valid src.producer (Core.Resolve.Retained.project (events [a,c])) d) :
    RecoveredImage.Run (line row boundary b suffix) src 6 15 [a,c,d] :=
  .next (chunk := d) cut
    (.checked (line := line row boundary b suffix) (j := 6)
      (page15 row boundary b suffix) (Nat.le_succ 5) tail decodeTail legalTail)

end
end RTDB.System.Multi.SuccessorRun
