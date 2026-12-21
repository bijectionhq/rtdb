import RTDB.System.Multi.AdvanceRoot
import RTDB.System.Multi.RewriteDrain
import RTDB.System.Multi.RecoveryLoss
import RTDB.System.Multi.TrimCompletion

set_option autoImplicit false

namespace RTDB.System.Multi.RepairedReentry

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open SuccessorRun (controlState readyAt)
open RecoveryLoss (partialState)
open PublicationReentry (candidate)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/-- Catch-up changes the slots and clock, but no installation or genesis.
Keep the actual opening assignment from the publication timeline. -/
theorem owners :
    ∃ wf : WriterFaithfulTenure (partialState row boundary b suffix),
      wf.epochOf 2 = 2 ∧ wf.writerKey = id :=
  ⟨ThirdTenure.retain (t := partialState row boundary b suffix)
    ((SuccessorRun.line row boundary b suffix).prefixAt 6).tenure rfl rfl, rfl, rfl⟩

theorem distinct :
    let actual := partialState row boundary b suffix
    let ideal := PublicationReentry.survivor row boundary b suffix
    history actual = history ideal ∧ actual ≠ ideal ∧
      actual.acc 3 2 = 18 ∧ actual.cseen 3 2 = 22 := by
  intro actual ideal
  refine ⟨rfl, ?_, rfl, rfl⟩
  intro eq
  exact Bool.noConfusion (show true = false from congrArg (fun s => s.created 3 2) eq)

def sent := _root_.Logkeeper.ControlPackets.packets HistoryA.hash []
  (controlState row boundary b suffix 18) 2 18 HistoryA.votes suffix [] 4

theorem partition :
    PacketRun HistoryA.hash [] ((partialState row boundary b suffix).log 2) 18 22
      (sent row boundary b suffix) :=
  (readyAt row boundary b suffix 18 (by decide)).partition
    (H := HistoryA.hash) (d0 := []) (start := 18) (past := []) .start suffix 4

variable [DecidableEq R] {V : Type} {disk : RootDisk Nat (List R) V}
  {policy : RootPolicy Nat (List R)} {hash : V → List R} {noRoot root : List R}
  {numeric mask base : Nat} {obj : Object Nat (List R) V} {db : Core.Incarnation}

/-- Modeled trim dispatch on the repaired roster, delivery to member one only.
The permission and transfer must refer to the same deployment under
the caller’s incarnation mapping. Native LK-16 authority remains external. -/
theorem handoff (permission : Reclaim.Replacement.Handoff ⟨db,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix numeric root mask base) obj) :
    let u := partialState row boundary b suffix
    Steps HistoryA.hash [] (controlState row boundary b suffix 22) u ∧
    ThirdTenure.Input u 22 ∧
    (∃ wf : WriterFaithfulTenure u, wf.epochOf 2 = 2 ∧ wf.writerKey = id) ∧
    CheckpointCovers HistoryA.hash [] u 18 ∧
    ∀ p, 18 < p → p ≤ 22 → MemberHolds u 1 2 p ∧ MemberHolds u 2 2 p ∧
      SegmentOpenable u 2 p := by
  intro u
  obtain ⟨_, path, covers, retired, _⟩ :=
    PhysicalRetirement.ordinary_round row boundary b suffix permission received
  have input := RecoveryLoss.input row boundary b suffix retired
  refine ⟨path, input, owners row boundary b suffix, covers, ?_⟩
  intro p lo hi
  have one : MemberHolds u 1 2 p := ⟨rfl, rfl, lo, hi⟩
  exact ⟨one, ⟨rfl, rfl, Nat.le_trans (by decide : 7 ≤ 19) lo, hi⟩,
    rfl, ⟨2, rfl⟩, SuccessorRun.liveGen, rfl, 1, by decide, one⟩

/-- Keep the four sent packet identities through the new tenure. The new
writer inherits 22, even though the repaired third member stops at 18. -/
theorem reopen (scope : Nat → Core.Incarnation)
    (permission : Reclaim.Replacement.Handoff ⟨scope numeric,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix numeric root mask base) obj) :
    let u := partialState row boundary b suffix
    let v := ThirdTenure.installed u 22
    Steps HistoryA.hash [] (controlState row boundary b suffix 22) v ∧
    _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] v 2 3 22 3 3 ∧
    ThirdTenure.Synchronized v 22 22 ∧
    (∃ old next, TenureHistorySteps HistoryA.hash [] u old v next ∧
      old.epochOf 2 = 2 ∧ old.writerKey = id ∧ next.epochOf 3 = 3) ∧
    v.trimBase 1 3 = 23 ∧
    ∀ t, Steps HistoryA.hash [] v t →
      Agree (history t) (history (controlState row boundary b suffix 22)) 22 ∧
      ∀ p, 18 < p → p ≤ 22 → ∃ packet, PacketRun.Holds (sent row boundary b suffix) p packet := by
  intro u v
  obtain ⟨path, h, ⟨wf, epoch, key⟩, _⟩ :=
    handoff row boundary b suffix permission received
  have current : wf.epochOf 2 ≤ u.ver := Nat.le_of_eq (epoch.trans h.version.symm)
  obtain ⟨openedPath, opened, ready, ⟨next, line, installed⟩, _, start, kept⟩ :=
    _root_.Logkeeper.RecurringPublication.reopen 49 3 3 HistoryA.inj
      (ThirdTenure.roundInput h) h.fresh h.absent h.unused
      (by rw [h.version]; decide) wf current (partition row boundary b suffix)
  exact ⟨path.trans openedPath, opened, ready, ⟨wf, next, line, epoch, key, installed⟩,
    start, kept⟩

end

open Compose
open Compose.SuccessorClaim.RegisterHistory (secondTurn thirdTurn lineage)
open MultiRoot.Advance (suffix state written rows transfer_iff)

set_option maxRecDepth 16384 in
set_option maxHeartbeats 8000000 in
/-- The selected Head publication at 19/20, with external control slots
at 16/17 and 21/22. Scope binds the numeric root to the serving incarnation.
The follower and the exact recovered journal are still recovery premises.
The claim result precedes ledger activation and delivery to the replica. -/
theorem selected {A : Type} [DecidableEq (Database.Slot A)]
    (r : ProducedSuffix.L0 (Database.Slot A)) (codec : Repr.Catalog.Pages.Codec FrozenClock.Clock)
    (control : Nat → Database.Slot A → Database.Slot A) (mark : Nat)
    (upload : ProducedSuffix.Upload) (issued checked : Nat)
    (keys : List (RootRef Nat (List (Database.Slot A))))
    (policy : RootPolicy Nat (List (Database.Slot A))) (noRoot : List (Database.Slot A))
    (room : RootPublication.margin issued checked = true) (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (MultiRoot.Advance.candidate r codec control mark).evidence
      18 (MultiRoot.Advance.candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (received : (MultiRoot.Advance.candidate r codec control mark).ref ∈ keys)
    (scope : Nat → DatabaseId) (bound : scope r.material.db = r.gates.db)
    (before : _root_.Logkeeper.HeadAnnex.Observation Nat)
    (head : before.record.head = 1) (version : before.record.version = 1)
    {backend : Backend A} {d : Compose.State backend} {apps : DatabaseId → Database.Replica}
    (journal : (backend.journal d.log r.gates.db).view.history =
      (List.range 22).map (fun i => rows r codec control (i+1)))
    (live : d.nodes 0 = .running 3 apps)
    (follower : (apps r.gates.db).writer = ⟨.follower, 2, 22⟩)
    (ticket : d.nextProposal ≤ maxProposal) (delivery : SuccessorClaim.Delivery)
    (delivered : delivery r.gates.db 3 3 (thirdTurn before).nonce = some d.nextProposal) :
    let tail := suffix r codec control
    let u := partialState r.row r.first r.data tail
    let v := ThirdTenure.installed u 22
    Steps HistoryA.hash [] (state r codec control 22) u ∧
    ThirdTenure.Input u 22 ∧ CheckpointCovers HistoryA.hash [] u 18 ∧
    Steps HistoryA.hash [] (state r codec control 22) v ∧
    ThirdTenure.Synchronized v 22 22 ∧
    (List.range 22).map (fun i => history v (i+1)) =
      (backend.journal d.log r.gates.db).view.history ∧
    (thirdTurn before).prior.record = (secondTurn before).seen ∧
    Next d (.replica r.gates.db 0 (.claim .none none))
      (d.applyCommand r.gates.db ⟨0,3⟩ apps (.claim .none none)) ∧
    SuccessorClaim.Won v (thirdTurn before) delivery
      (emitted d (.replica r.gates.db 0 (.claim .none none))) 3 3 3 r.gates.db
      ⟨0,3⟩ .none 3 22 d.nextProposal := by
  intro tail u v
  have transfer := (transfer_iff r codec control mark upload issued checked keys policy noRoot
    room mask admits named).mpr received
  have permission := (RewriteDrain.survivors r codec).1
  obtain ⟨path, input, _, covers, _⟩ :=
    handoff r.row r.first r.data tail (numeric := r.material.db)
      (root := r.material.digest (written r codec mark)) (mask := min mark 18)
      (base := r.material.maskingBase) permission transfer
  have scoped : Reclaim.Replacement.Handoff ⟨scope r.material.db,18⟩ 11 18 22 := by
    rw [bound]
    exact permission
  obtain ⟨opened, _, ready, _⟩ :=
    reopen r.row r.first r.data tail (numeric := r.material.db)
      (root := r.material.digest (written r codec mark)) (mask := min mark 18)
      (base := r.material.maskingBase) scope scoped transfer
  have turn := (lineage before head version).2.1
  refine ⟨path, input, covers, opened, ready, ?_, rfl,
    ThirdTenure.claim (db := r.gates.db) input live follower ticket
      (thirdTurn before) delivery turn.observed delivered⟩
  refine Eq.trans ?_ journal.symm
  apply List.map_congr_left
  intro i mem
  exact (ThirdTenure.anchor input (by decide : 18 < 22)).2.2.2 (i+1) (List.mem_range.mp mem)

end RTDB.System.Multi.RepairedReentry
