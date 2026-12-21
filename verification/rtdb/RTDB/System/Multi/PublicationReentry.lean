import RTDB.System.Compose.RegisterHistory
import RTDB.System.Multi.ThirdTenure

set_option autoImplicit false

namespace RTDB.System.Multi.PublicationReentry

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.RecurringPublication (attested attest checkpoint cycle)
open SuccessorRun (controlState liveGen readyAt)
open HistoryA (votes)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/- The index is physical throughout. The caller supplies one record function,
including the rewrite and all four following controls. Its decoding and
application legality are distinct obligations of the publication producer. -/
def seal18 := attested HistoryA.hash [] (controlState row boundary b suffix 17)
  2 17 (suffix 18) votes

def candidate (db : Nat) (root : List R) (mask base : Nat) :=
  checkpoint db root mask base 2 (seal18 row boundary b suffix)

def survivor := removeSegment (trimMember (controlState row boundary b suffix 22) 1 2 18) 1

theorem steps17 :
    Steps HistoryA.hash [] (SuccessorRun.through15 row boundary b suffix)
      (controlState row boundary b suffix 17) :=
  (readyAt row boundary b suffix 15 (by decide)).steps HistoryA.hash [] suffix 2 (by decide)

theorem reachable17 : Reachable HistoryA.hash [] (controlState row boundary b suffix 17) :=
  (steps17 row boundary b suffix).reachable (SuccessorRun.reachable15 row boundary b suffix)

theorem reachable18 : Reachable HistoryA.hash [] (controlState row boundary b suffix 18) :=
  ((readyAt row boundary b suffix 17 (by decide)).steps HistoryA.hash [] suffix 1
    (by decide)).reachable (reachable17 row boundary b suffix)

theorem installed18 :
    (Evidence.committed 2 (seal18 row boundary b suffix)).Installed HistoryA.hash []
      (controlState row boundary b suffix 18) 18 (seal18 row boundary b suffix).chain :=
  (attest HistoryA.inj (reachable17 row boundary b suffix)
    (readyAt row boundary b suffix 17 (by decide)) (suffix 18) (by decide)).2.2.2.2.2

def seal20 := attested HistoryA.hash [] (controlState row boundary b suffix 19)
  2 19 (suffix 20) votes

theorem reachable19 : Reachable HistoryA.hash [] (controlState row boundary b suffix 19) :=
  ((readyAt row boundary b suffix 18 (by decide)).steps HistoryA.hash [] suffix 1
    (by decide)).reachable (reachable18 row boundary b suffix)

theorem reachable20 : Reachable HistoryA.hash [] (controlState row boundary b suffix 20) :=
  ((readyAt row boundary b suffix 19 (by decide)).steps HistoryA.hash [] suffix 1
    (by decide)).reachable (reachable19 row boundary b suffix)

theorem installed20 :
    (Evidence.committed 2 (seal20 row boundary b suffix)).Installed HistoryA.hash []
      (controlState row boundary b suffix 20) 20 (seal20 row boundary b suffix).chain :=
  (attest HistoryA.inj (reachable19 row boundary b suffix)
    (readyAt row boundary b suffix 19 (by decide)) (suffix 20) (by decide)).2.2.2.2.2

/-- Reported rows determine every slot of the suffix. Authenticate a
slice once against the installed checkpoint, without evaluating the chain
of all the earlier packets at each response position. -/
private def suffixPage (floor target : Nat) (afterData : 8 ≤ floor) (le : floor ≤ target)
    (attestation : BatchSeal (List R))
    (reached : Reachable HistoryA.hash [] (controlState row boundary b suffix target))
    (installed : (Evidence.committed 2 attestation).Installed HistoryA.hash []
      (controlState row boundary b suffix target) target attestation.chain) :
    Log.Logkeeper.VerifiedPage HistoryA.hash [] (controlState row boundary b suffix target) := by
  classical
  let s := controlState row boundary b suffix target
  let cp : Checkpoint (List R) R :=
    ⟨target, attestation.chain, history s, .committed 2 attestation⟩
  have verified : cp.Verified HistoryA.hash [] s := verified_cut HistoryA.inj reached installed
  let slots := List.range' (floor+1) (target-floor)
  refine ⟨cp, verified, floor, slots.map suffix, ?_, ?_⟩
  · simp only [slots, List.length_map, List.length_range', cp]
    omega
  · intro i hi
    have inside : i < target - floor := by simpa [slots] using hi
    have inLog : history s (floor+i+1) = suffix (floor+i+1) := by
      have hot : s.head = .hot 2 := (readyAt row boundary b suffix target (by omega)).hot
      rw [history, hot]
      exact (readyAt row boundary b suffix 8 (Nat.le_refl _)).runRows suffix
        (target - 8) (floor+i+1) (by omega) (by omega)
    refine ⟨chainTo HistoryA.hash [] (history s) (floor+i), history s, ?_⟩
    simp only [slots, List.getElem_map, List.getElem_range', Nat.one_mul,
      show floor + 1 + i = floor + i + 1 by omega, ← inLog]
    have walk := chainTo_eq_extend HistoryA.hash [] (history s) (floor+i+1)
      (cp.through - (floor+i+1))
    have covered : floor+i+1 ≤ cp.through := by change _ ≤ target; omega
    rw [Nat.add_sub_of_le covered] at walk
    exact walk.symm.trans ((reachable_inv HistoryA.inj reached).verified_history verified).1

def page18 : Log.Logkeeper.VerifiedPage HistoryA.hash [] (controlState row boundary b suffix 18) :=
  suffixPage row boundary b suffix 15 18 (by decide) (by decide) (seal18 row boundary b suffix)
    (reachable18 row boundary b suffix) (installed18 row boundary b suffix)

def page20 : Log.Logkeeper.VerifiedPage HistoryA.hash [] (controlState row boundary b suffix 20) :=
  suffixPage row boundary b suffix 18 20 (by decide) (by decide) (seal20 row boundary b suffix)
    (reachable20 row boundary b suffix) (installed20 row boundary b suffix)

open RecoveredImage (Source Chunk events)

theorem decoded18 {V A : Type} (src : Source R V A)
    {a c d e : Chunk V A} {fs : List (Core.Framed V)}
    (prior : RecoveredImage.Run (SuccessorRun.line row boundary b suffix) src 6 15 [a,c,d])
    (read : pageFrames src.basis src.openFrame 15 (page18 row boundary b suffix).records = some fs)
    (decoded : fs.mapM (src.codec.read src.basis) = some e)
    (legal : Record.Valid src.producer (Core.Resolve.Retained.project (events [a,c,d])) e) :
    RecoveredImage.Run (SuccessorRun.sealLine row boundary b suffix) src 7 18 [a,c,d,e] :=
  .next (chunk := e) (SuccessorRun.atPublication row boundary b suffix prior (Nat.le_refl _))
    (.checked (line := SuccessorRun.sealLine row boundary b suffix) (j := 7)
      (page18 row boundary b suffix) (Nat.le_succ 6) read decoded legal)

theorem decoded20 {V A : Type} (src : Source R V A)
    {a c d e f : Chunk V A} {fs : List (Core.Framed V)}
    (prior : RecoveredImage.Run (SuccessorRun.sealLine row boundary b suffix) src 7 18 [a,c,d,e])
    (read : pageFrames src.basis src.openFrame 18 (page20 row boundary b suffix).records = some fs)
    (decoded : fs.mapM (src.codec.read src.basis) = some f)
    (legal : Record.Valid src.producer (Core.Resolve.Retained.project (events [a,c,d,e])) f) :
    RecoveredImage.Run (SuccessorRun.sealLine row boundary b suffix) src 8 20 [a,c,d,e,f] :=
  .next (chunk := f) prior
    (.checked (line := SuccessorRun.sealLine row boundary b suffix) (j := 8)
      (page20 row boundary b suffix) (Nat.le_succ 7) read decoded legal)

theorem steps22 :
    Steps HistoryA.hash [] (controlState row boundary b suffix 18)
      (controlState row boundary b suffix 22) :=
  (readyAt row boundary b suffix 18 (by decide)).steps HistoryA.hash [] suffix 4 (by decide)

theorem ready22 :
    _root_.Logkeeper.ControlPackets.Ready (controlState row boundary b suffix 22)
      2 2 39 22 liveGen votes :=
  readyAt row boundary b suffix 22 (by decide)

/-- Reporting additional control packets leaves the previous seal,
installation order, generation records and untrimmed voter unchanged. -/
private structure Fixed (s : ThirdTenure.Keeper R) : Prop where
  times : s.installed = upd (upd (fun _ => none) 1 (some 4)) 2 (some 39)
  gens : s.gen = (SuccessorRun.throughB row boundary b).gen
  sealed : s.sealed 1 = some ⟨6, votes, 39⟩
  free : s.inv 2 = none
  absent : s.keys 3 = .absent
  drawn : s.drawn = [2,1]
  trim : s.trimBase 2 2 = 7

private theorem fixed (n : Nat) : Fixed row boundary b (controlState row boundary b suffix n) := by
  unfold controlState
  induction n - 8 with
  | zero => exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩
  | succ _ h => exact ⟨h.times, h.gens, h.sealed, h.free, h.absent, h.drawn, h.trim⟩

private theorem retainEpochs {s t : ThirdTenure.Keeper R} (wf : WriterFaithfulTenure s)
    (key : wf.writerKey = id) (one : wf.epochOf 1 = 1) (two : wf.epochOf 2 = 2)
    (times : t.installed = s.installed) (gens : t.gen = s.gen) :
    ∃ wf : WriterFaithfulTenure t, wf.writerKey = id ∧ wf.epochOf 1 = 1 ∧ wf.epochOf 2 = 2 :=
  ⟨ThirdTenure.retain wf times gens, key, one, two⟩

private theorem prior (n : Nat) :
    ∃ wf : WriterFaithfulTenure (controlState row boundary b suffix n),
      wf.writerKey = id ∧ wf.epochOf 1 = 1 ∧ wf.epochOf 2 = 2 := by
  let line := SuccessorRun.line row boundary b suffix
  have kept := (line.interval (by decide : 2 ≤ 6)).tenureExtends
  have now := fixed row boundary b suffix n
  have old := fixed row boundary b suffix 15
  exact retainEpochs (line.prefixAt 6).tenure (line.prefixAt 6).rooted.tenureHistory.writerKey_eq
    ((kept.keepsEpoch 1 4 rfl).trans rfl) ((kept.keepsEpoch 2 39 rfl).trans rfl)
    (now.times.trans old.times.symm) (now.gens.trans old.gens.symm)

/-- A repair, voter trim or predecessor removal with the same installation
and generation arrays preserves the actual epochs from the timeline. -/
theorem tenureAt (n : Nat) {t : ThirdTenure.Keeper R}
    (times : t.installed = (controlState row boundary b suffix n).installed)
    (gens : t.gen = (controlState row boundary b suffix n).gen) :
    ∃ wf : WriterFaithfulTenure t, wf.writerKey = id ∧
      ∀ i time, t.installed i = some time → wf.epochOf i < 3 := by
  obtain ⟨prior, key, one, two⟩ := prior row boundary b suffix n
  obtain ⟨wf, same, first, second⟩ := retainEpochs prior key one two times gens
  refine ⟨wf, same, ?_⟩
  intro i time active
  by_cases right : i = 2
  · rw [right, second]; decide
  by_cases left : i = 1
  · rw [left, first]; decide
  simp [times, (fixed row boundary b suffix n).times, upd, right, left] at active

private theorem unchanged (tip : ThirdTenure.Keeper R) :
    history (removeSegment (trimMember tip 1 2 18) 1) = history tip := rfl

private theorem right (p : Nat) (lo : 7 ≤ p) (hi : p ≤ 22) :
    MemberHolds (survivor row boundary b suffix) 2 2 p := by
  have ready := ready22 row boundary b suffix
  have first := (fixed row boundary b suffix 22).trim
  exact ⟨ready.present₂.1, ready.present₂.2, Nat.le_trans (Nat.le_of_eq first) lo,
    Nat.le_trans hi (Nat.le_of_eq ready.second.symm)⟩

private theorem retireOwner {s : ThirdTenure.Keeper R} (wf : WriterFaithfulTenure s)
    (key : wf.writerKey = id) (epoch : wf.epochOf 2 = 2) :
    ∃ wf : WriterFaithfulTenure (removeSegment (trimMember s 1 2 18) 1),
      wf.epochOf 2 = 2 ∧ wf.writerKey = id :=
  ⟨ThirdTenure.retain (t := removeSegment (trimMember s 1 2 18) 1) wf rfl rfl, epoch, key⟩

/-- Structural ownership, independent of whether the receiver got the object. -/
theorem owners :
    ∃ wf : WriterFaithfulTenure (survivor row boundary b suffix),
      wf.epochOf 2 = 2 ∧ wf.writerKey = id := by
  obtain ⟨wf, key, _, epoch⟩ := prior row boundary b suffix 22
  exact retireOwner wf key epoch

private theorem retiredInput {s t : ThirdTenure.Keeper R}
    (start : Fixed row boundary b s) (frame : Fixed row boundary b t)
    (ready : _root_.Logkeeper.ControlPackets.Ready t 2 2 39 22 liveGen votes)
    (counted : t.wcommit 2 = 22) (wf : WriterFaithfulTenure s) (key : wf.writerKey = id)
    (oneEpoch : wf.epochOf 1 = 1) (twoEpoch : wf.epochOf 2 = 2)
    (input : RepeatedFence.Input HistoryA.hash [] (removeSegment (trimMember t 1 2 18) 1) 2 2 22)
    (next : WriterFaithfulTenure (removeSegment (trimMember t 1 2 18) 1))
    (line : TenureHistorySteps HistoryA.hash [] s wf (removeSegment (trimMember t 1 2 18) 1) next) :
    ThirdTenure.Input (removeSegment (trimMember t 1 2 18) 1) 22 := by
  have fresh : t.gen 3 = none := (congrFun frame.gens 3).trans rfl
  have unused : 3 ∉ t.drawn := by rw [frame.drawn]; decide
  refine ⟨input.reached, input.hot, ready.version, ready.gen, input.tip, counted, input.ack,
    input.free, input.left, input.right, input.first, input.second, fresh, frame.absent, unused,
    next, line.extends.sameWriterKey.trans key, ?_⟩
  intro i time active
  have original : s.installed i = some time :=
    (congrFun (start.times.trans frame.times.symm) i).trans active
  rw [line.extends.keepsEpoch i time original]
  by_cases second : i = 2
  · rw [second, twoEpoch]; decide
  by_cases one : i = 1
  · rw [one, oneEpoch]; decide
  simp [start.times, upd, second, one] at original

variable [DecidableEq R] {V : Type} {disk : RootDisk Nat (List R) V}
  {policy : RootPolicy Nat (List R)} {hash : V → List R} {noRoot root : List R}
  {db mask base : Nat} {obj : Object Nat (List R) V}

/-- SPEC §9.3 A3–A4, CONTRACT §§1,4. The transfer selects the re-attested
report, not the pre-send commit. This is an ideal path. Reader release,
all-member trim dispatch and authenticated recovery are separate cuts. -/
theorem handoff (received : Transfer disk policy hash noRoot
    (candidate row boundary b suffix db root mask base) obj) :
    let u := survivor row boundary b suffix
    Steps HistoryA.hash [] (controlState row boundary b suffix 22) u ∧
    ThirdTenure.Input u 22 ∧ CheckpointCovers HistoryA.hash [] u 18 ∧
    Agree (history u) (history (controlState row boundary b suffix 18)) 18 ∧
    (∀ p, 18 < p → p ≤ 22 →
      MemberHolds u 1 2 p ∧ MemberHolds u 2 2 p ∧ SegmentOpenable u 2 p) ∧
    Steps HistoryA.hash [] (controlState row boundary b suffix 17) u := by
  intro u
  have start := fixed row boundary b suffix 17
  have frame := fixed row boundary b suffix 22
  obtain ⟨wf, key, oneEpoch, twoEpoch⟩ := prior row boundary b suffix 17
  obtain ⟨path, input, covers, same, held, _, _, next, line, _, _, retired⟩ :=
    cycle (db := db) (root := root) (mask := mask) (base := base) (q := 2)
      HistoryA.inj (reachable17 row boundary b suffix)
      (readyAt row boundary b suffix 17 (by decide)) wf
      rfl start.free start.sealed (suffix 18) suffix 3 (by decide) received
  refine ⟨retired, ?_, covers, same, ?_, path⟩
  · have counted : (controlState row boundary b suffix 22).wcommit 2 = 22 := by
      rw [SuccessorRun.nextState row boundary b suffix 21 (by decide)]
      rfl
    exact retiredInput row boundary b start frame (ready22 row boundary b suffix)
      counted wf key oneEpoch twoEpoch input next line
  · intro p lo hi
    obtain ⟨left, readable⟩ := held p lo hi
    exact ⟨left, right row boundary b suffix p (Nat.le_trans (by decide : 7 ≤ 19) lo) hi, readable⟩

omit [DecidableEq R] in
theorem asymmetric :
    let u := survivor row boundary b suffix
    ¬ MemberHolds u 1 2 18 ∧ MemberHolds u 2 2 18 ∧
    history u = history (controlState row boundary b suffix 22) := by
  intro u
  exact ⟨fun h => Nat.not_succ_le_self 18 h.2.2.1,
    right row boundary b suffix 18 (by decide) (by decide),
    unchanged (controlState row boundary b suffix 22)⟩

/-- The sealed end is the last surviving report. The opening copies its
logical prefix, and leaves room for a boundary and a data packet. -/
theorem reenter (received : Transfer disk policy hash noRoot
    (candidate row boundary b suffix db root mask base) obj) :
    let u := survivor row boundary b suffix
    let v := ThirdTenure.installed u 22
    Steps HistoryA.hash [] u v ∧
    _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] v 2 3 22 3 3 ∧
    ThirdTenure.Synchronized v 22 22 ∧
    (∃ wf : WriterFaithfulTenure v, wf.epochOf 3 = 3 ∧ wf.opener 3 = some 3 ∧
      wf.ownerOf 3 = 3) ∧
    (∀ t, Steps HistoryA.hash [] v t → Agree (history t)
      (history (controlState row boundary b suffix 22)) 22) ∧
    ∀ first data : R,
      let a := _root_.Logkeeper.ControlPackets.report v 3 22 first votes
      let z := _root_.Logkeeper.ControlPackets.report a 3 23 data votes
      Steps HistoryA.hash [] v z ∧ ThirdTenure.Synchronized z 22 24 ∧
      Acked z 3 24 ∧ history z 24 = data ∧ 24 + 47 = (Successor.genesis 3 22 49).lastAllowed := by
  intro u v
  have h := (handoff row boundary b suffix received).2.1
  have start := ThirdTenure.initial h
  refine ⟨ThirdTenure.path h, ThirdTenure.opened h, start, ThirdTenure.tenure h,
    ?_, ?_⟩
  · intro t later
    rw [← unchanged (controlState row boundary b suffix 22)]
    exact (ThirdTenure.predecessor h later).2.2.1
  intro first data a z
  have room := (_root_.Logkeeper.RecurringPublication.pairRoom 3 22 49).mpr (by decide)
  obtain ⟨one, active, _⟩ := ThirdTenure.packet start first room.1
  obtain ⟨two, ready, _, ack, _, slot⟩ := ThirdTenure.packet active data room.2
  exact ⟨one.trans two, ready, ack, slot, rfl⟩

end
open Compose
open Compose.SuccessorClaim.RegisterHistory (initial secondTurn thirdTurn lineage)

set_option maxRecDepth 16384 in
set_option maxHeartbeats 500000 in
/-- One register origin fixes both turns. The caller supplies the recovered
follower and its journal binding, ticket room and private delivery. A local
keeper report by itself identifies neither a database nor a recipient. -/
theorem claim {A V : Type} [DecidableEq (Database.Slot A)]
    (row : Nat → Database.Slot A) (boundary b : Database.Slot A)
    (suffix : Nat → Database.Slot A)
    {disk : RootDisk Nat (List (Database.Slot A)) V}
    {policy : RootPolicy Nat (List (Database.Slot A))} {hash : V → List (Database.Slot A)}
    {noRoot root : List (Database.Slot A)} {db mask base : Nat}
    {obj : Object Nat (List (Database.Slot A)) V}
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix db root mask base) obj)
    (before : _root_.Logkeeper.HeadAnnex.Observation Nat)
    (head : before.record.head = 1) (version : before.record.version = 1)
    (scope : Nat → DatabaseId) {backend : Backend A} {d : Compose.State backend}
    {apps : DatabaseId → Database.Replica}
    (journal : (backend.journal d.log (scope db)).view.history =
      (List.range 22).map (fun i => history (controlState row boundary b suffix 22) (i+1)))
    (live : d.nodes 0 = .running 3 apps)
    (follower : (apps (scope db)).writer = ⟨.follower, 2, 22⟩)
    (ticket : d.nextProposal ≤ maxProposal) (delivery : SuccessorClaim.Delivery)
    (delivered : delivery (scope db) 3 3 (thirdTurn before).nonce = some d.nextProposal) :
    let u := survivor row boundary b suffix
    let v := ThirdTenure.installed u 22
    let second := secondTurn before
    let third := thirdTurn before
    SuccessorClaim.RegisterHistory.Step (initial before) second 1 2 2 ∧
    SuccessorClaim.RegisterHistory.Step ((initial before).advance second) third 2 3 3 ∧
    (List.range 22).map (fun i => history v (i+1)) =
      (backend.journal d.log (scope db)).view.history ∧
    Next d (.replica (scope db) 0 (.claim .none none))
      (d.applyCommand (scope db) ⟨0,3⟩ apps (.claim .none none)) ∧
    SuccessorClaim.Won v third delivery (emitted d (.replica (scope db) 0 (.claim .none none)))
      3 3 3 (scope db) ⟨0,3⟩ .none 3 22 d.nextProposal := by
  intro u v second third
  have h := (handoff row boundary b suffix received).2.1
  obtain ⟨first, next, _⟩ := lineage before head version
  refine ⟨first, next, ?_, ThirdTenure.claim (db := scope db) h live follower ticket
    third delivery next.observed delivered⟩
  refine Eq.trans ?_ journal.symm
  apply List.map_congr_left
  intro i mem
  rw [← unchanged (controlState row boundary b suffix 22)]
  exact (ThirdTenure.anchor h (by decide : 18 < 22)).2.2.2 (i+1) (List.mem_range.mp mem)

end RTDB.System.Multi.PublicationReentry
