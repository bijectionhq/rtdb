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
set_option maxHeartbeats 8000000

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

/-- The proof walk is over the untrimmed writer history. It reads exactly
the new records, including the two predecessors of the rewrite. -/
def page18 : Log.Logkeeper.VerifiedPage HistoryA.hash [] (controlState row boundary b suffix 18) where
  checkpoint := ⟨18, (seal18 row boundary b suffix).chain,
    history (controlState row boundary b suffix 18), .committed 2 (seal18 row boundary b suffix)⟩
  verified := by
    classical
    exact verified_cut HistoryA.inj (reachable18 row boundary b suffix)
      (installed18 row boundary b suffix)
  after := 15
  records := [suffix 16, suffix 17, suffix 18]
  available := Nat.le_refl 18
  proofAt := by
    intro i hi
    change i < 3 at hi
    let log := history (controlState row boundary b suffix 18)
    refine ⟨chainTo HistoryA.hash [] log (15+i), log, ?_⟩
    have slots : i = 0 ∨ i = 1 ∨ i = 2 := by omega
    rcases slots with rfl | rfl | rfl <;> rfl

def page20 : Log.Logkeeper.VerifiedPage HistoryA.hash [] (controlState row boundary b suffix 20) where
  checkpoint := ⟨20, (seal20 row boundary b suffix).chain,
    history (controlState row boundary b suffix 20), .committed 2 (seal20 row boundary b suffix)⟩
  verified := by
    classical
    exact verified_cut HistoryA.inj (reachable20 row boundary b suffix)
      (installed20 row boundary b suffix)
  after := 18
  records := [suffix 19, suffix 20]
  available := Nat.le_refl 20
  proofAt := by
    intro i hi
    change i < 2 at hi
    let log := history (controlState row boundary b suffix 20)
    refine ⟨chainTo HistoryA.hash [] log (18+i), log, ?_⟩
    have slots : i = 0 ∨ i = 1 := by omega
    rcases slots with rfl | rfl <;> rfl

open RecoveredImage (Source Chunk events)

theorem decoded18 {V A : Type} (src : Source R V A)
    {a c d e : Chunk V A} {fs : List (Core.Framed V)}
    (prior : RecoveredImage.Run (SuccessorRun.line row boundary b suffix) src 6 15 [a,c,d])
    (read : pageFrames src.basis src.openFrame 15 (page18 row boundary b suffix).records = some fs)
    (decoded : fs.mapM (src.codec.read src.basis) = some e)
    (legal : Record.Valid src.producer (Core.Resolve.Retained.project (events [a,c,d])) e) :
    RecoveredImage.Run (SuccessorRun.sealLine row boundary b suffix) src 7 18 [a,c,d,e] :=
  .next (chunk := e) (SuccessorRun.atPublication row boundary b suffix prior le_rfl)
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

private def prior := ThirdTenure.retain (t := controlState row boundary b suffix 17)
  (((SuccessorRun.line row boundary b suffix).prefixAt 6).tenure) rfl rfl

/-- Structural ownership, independent of whether the receiver got the object. -/
theorem owners :
    ∃ wf : WriterFaithfulTenure (survivor row boundary b suffix),
      wf.epochOf 2 = 2 ∧ wf.writerKey = id :=
  ⟨ThirdTenure.retain (t := survivor row boundary b suffix) (prior row boundary b suffix) rfl rfl, rfl, rfl⟩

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
  have sealed : (controlState row boundary b suffix 17).sealed 1 =
      some ⟨6, votes, 39⟩ := rfl
  obtain ⟨path, input, covers, same, held, _, _, next, line, epoch, ver, retired⟩ :=
    cycle (db := db) (root := root) (mask := mask) (base := base) (q := 2)
      HistoryA.inj (reachable17 row boundary b suffix)
      (readyAt row boundary b suffix 17 (by decide)) (prior row boundary b suffix)
      rfl rfl sealed (suffix 18) suffix 3 (by decide) received
  refine ⟨retired, ?_, covers, same, ?_, path⟩
  · refine ⟨input.reached, input.hot, ver, rfl, input.tip, rfl, input.ack, input.free,
      input.left, input.right, input.first, input.second, rfl, rfl,
      show 3 ∉ [2,1] by decide, next, line.extends.sameWriterKey.trans rfl, ?_⟩
    intro i time active
    change upd (upd (fun _ => none) 1 (some 4)) 2 (some 39) i = some time at active
    rw [line.extends.keepsEpoch i time active]
    by_cases second : i = 2
    · subst i; exact Nat.lt_succ_self 2
    by_cases one : i = 1
    · subst i; exact show 1 < 3 by decide
    simp [upd, second, one] at active
  · intro p lo hi
    obtain ⟨left, readable⟩ := held p lo hi
    exact ⟨left, ⟨rfl, rfl, Nat.le_trans (by decide : 7 ≤ 19) lo, hi⟩, readable⟩

theorem asymmetric :
    let u := survivor row boundary b suffix
    ¬ MemberHolds u 1 2 18 ∧ MemberHolds u 2 2 18 ∧
    history u = history (controlState row boundary b suffix 22) := by
  intro u
  exact ⟨fun h => Nat.not_succ_le_self 18 h.2.2.1, ⟨rfl, rfl, (by decide : 7 ≤ 18), (by decide : 18 ≤ 22)⟩, rfl⟩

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
    fun _ later => (ThirdTenure.predecessor h later).2.2.1, ?_⟩
  intro first data a z
  have room := (_root_.Logkeeper.RecurringPublication.pairRoom 3 22 49).mpr (by decide)
  obtain ⟨one, active, _⟩ := ThirdTenure.packet start first room.1
  obtain ⟨two, ready, _, ack, _, slot⟩ := ThirdTenure.packet active data room.2
  exact ⟨one.trans two, ready, ack, slot, rfl⟩

end
open Compose
open Compose.SuccessorClaim.RegisterHistory (initial secondTurn thirdTurn lineage)

set_option maxRecDepth 16384 in
set_option maxHeartbeats 8000000 in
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
  exact (ThirdTenure.anchor h (by decide : 18 < 22)).2.2.2 (i+1) (List.mem_range.mp mem)

end RTDB.System.Multi.PublicationReentry
