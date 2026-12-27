import RTDB.System.Multi.AdvanceRoot
import RTDB.System.Multi.RewriteDrain
import RTDB.System.Multi.RecoveryLoss
import RTDB.System.Multi.TrimCompletion

set_option autoImplicit false

namespace RTDB.System.Multi.RepairedReentry

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootDisk RootPolicy RootRef Transfer)
open RTDB.Log.RootRecurrence (Advanced advance nextRequest)
open SuccessorRun (controlState readyAt)
open RecoveryLoss (partialState)
open PublicationReentry (candidate)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/-- Perform the same physical retirement on the repaired and uninterrupted journals.
The installation times and generation records used to assign epochs agree. -/
private theorem retiredFrame :
    let actual := partialState row boundary b suffix
    let ideal := PublicationReentry.survivor row boundary b suffix
    history actual = history ideal ∧ actual.installed = ideal.installed ∧ actual.gen = ideal.gen := by
  have preserve (s t : ThirdTenure.Keeper R) (journal : history s = history t)
      (times : s.installed = t.installed) (gens : s.gen = t.gen) :
      let a := removeSegment (trimMember s 1 2 18) 1
      let b := removeSegment (trimMember t 1 2 18) 1
      history a = history b ∧ a.installed = b.installed ∧ a.gen = b.gen :=
    ⟨journal, times, gens⟩
  have frame := PhysicalRetirement.repair_frame row boundary b suffix
  exact preserve _ _ frame.1 frame.2.1 frame.2.2

theorem partialHistory :
    history (partialState row boundary b suffix) =
      history (controlState row boundary b suffix 22) := by
  have preserve (s : ThirdTenure.Keeper R) :
      history (removeSegment (trimMember s 1 2 18) 1) = history s := rfl
  exact (retiredFrame row boundary b suffix).1.trans (preserve _)

/-- Catch-up changes the slots and clock, but no installation or genesis.
Keep the actual opening assignment from the publication timeline. -/
theorem owners :
    ∃ wf : WriterFaithfulTenure (partialState row boundary b suffix),
      wf.epochOf 2 = 2 ∧ wf.writerKey = id := by
  obtain ⟨wf, epoch, key⟩ := PublicationReentry.owners row boundary b suffix
  have frame := retiredFrame row boundary b suffix
  have keep {s t : ThirdTenure.Keeper R} (wf : WriterFaithfulTenure s)
      (epoch : wf.epochOf 2 = 2) (key : wf.writerKey = id) (times : t.installed = s.installed)
      (gens : t.gen = s.gen) :
      ∃ wf : WriterFaithfulTenure t, wf.epochOf 2 = 2 ∧ wf.writerKey = id :=
    ⟨ThirdTenure.retain wf times gens, epoch, key⟩
  exact keep wf epoch key frame.2.1 frame.2.2

theorem distinct :
    let actual := partialState row boundary b suffix
    let ideal := PublicationReentry.survivor row boundary b suffix
    history actual = history ideal ∧ actual ≠ ideal ∧
      actual.acc 3 2 = 18 ∧ actual.cseen 3 2 = 22 := by
  intro actual ideal
  have observe (s : ThirdTenure.Keeper R) (seen : s.cseen 3 2 = 22) :
      (removeSegment (trimMember s 1 2 18) 1).cseen 3 2 = 22 := seen
  refine ⟨(retiredFrame row boundary b suffix).1, ?_, rfl,
    observe _ (PhysicalRetirement.repair_observed row boundary b suffix)⟩
  intro eq
  exact Bool.noConfusion (show true = false from congrArg (fun s => s.created 3 2) eq)

def sent := _root_.Logkeeper.ControlPackets.packets HistoryA.hash []
  (controlState row boundary b suffix 18) 2 18 HistoryA.votes suffix [] 4

theorem partition :
    PacketRun HistoryA.hash [] ((partialState row boundary b suffix).log 2) 18 22
      (sent row boundary b suffix) :=
  (readyAt row boundary b suffix 18 (by decide)).partition
    (H := HistoryA.hash) (d0 := []) (start := 18) (past := []) .start suffix 4

open SuccessorRun (liveGen)
open RecoveryLoss (wipe both)
open RecoveredImage (DirectCut)

/-- This response set belongs to the selected round, independently of
which member supplied a retained page. -/
theorem fixedPair {s : ThirdTenure.Keeper R} {q n : Nat}
    (h : RepeatedFence.Input HistoryA.hash [] s 2 q n) :
    ∀ j ∈ liveGen.members, HistoryA.votes j = true → s.Present j 2 ∧ s.acc j 2 = n := by
  intro j _ vote
  unfold HistoryA.votes at vote
  rcases of_decide_eq_true vote with rfl | rfl
  · exact ⟨h.left, h.first⟩
  · exact ⟨h.right, h.second⟩

/-- Works for the invocation chosen by the next work item. Neither the
checkpoint position nor the new writer's identity selects the voters. -/
theorem singleRoute {s : ThirdTenure.Keeper R} {q n k : Nat}
    (h : RepeatedFence.Input HistoryA.hash [] s 2 q n) (member : k ∈ liveGen.members) :
    RepeatedFence.Input HistoryA.hash [] (wipe s k) 2 q n ↔ k = 3 := by
  constructor
  · intro after
    change k ∈ [1,2,3] at member
    simp at member
    rcases member with rfl | rfl | rfl
    · exact (Bool.noConfusion (show true = false from after.left.2))
    · exact (Bool.noConfusion (show true = false from after.right.2))
    · rfl
  · rintro rfl
    obtain ⟨g, gen, _⟩ := h.header
    have loss : Step HistoryA.hash [] s (wipe s 3) := .wipe s 3 2 g gen
    exact ⟨(Steps.tail .refl loss).reachable h.reached, h.hot, h.header, h.tip, h.ack,
      h.free, h.left, h.right, h.first, h.second⟩

/-- The selected transfer reports are on the earlier segment. Their
identity alone supplies neither a protected flight nor a funding page. -/
theorem reportAfterOne (rows : Nat → R) :
    ∀ a ∈ HistoryA.reports (HistoryA.batch3 rows), decide (a.keeper = 1) = false →
      a.keeper = 2 := by
  intro a member alive
  simp only [HistoryA.reports, List.mem_cons, List.not_mem_nil, or_false] at member
  rcases member with rfl | rfl
  · exact Bool.noConfusion (show true = false from alive)
  · rfl

/-- With both selected voters gone, the first and last openable positions
must come from the same third slot. No common trim ceiling is required. -/
theorem thirdOnly {s : ThirdTenure.Keeper R} {floor tip : Nat}
    (gen : s.gen 2 = some liveGen) (lt : floor < tip) :
    (∀ p, floor < p → p ≤ tip → SegmentOpenable (both s) 2 p) ↔
      (both s).dropped 2 = false ∧ KeyOpenable (both s) 2 ∧
        Membership.Whole (both s) 3 2 floor tip := by
  constructor
  · intro read
    have unique : ∀ p, floor < p → p ≤ tip → MemberHolds (both s) 3 2 p := by
      intro p lo hi
      obtain ⟨_, _, g, hg, j, hj, held⟩ := read p lo hi
      have same : g = liveGen := Option.some.inj (hg.symm.trans gen)
      subst g
      change j ∈ [1,2,3] at hj
      simp at hj
      rcases hj with rfl | rfl | rfl
      · exact Bool.noConfusion (show true = false from held.2.1)
      · exact Bool.noConfusion (show true = false from held.2.1)
      · exact held
    obtain ⟨kept, key, _⟩ := read tip lt (Nat.le_refl _)
    obtain ⟨created, alive, low, _⟩ := unique (floor+1) (Nat.lt_succ_self _) lt
    exact ⟨kept, key, ⟨created, alive⟩, low, (unique tip lt (Nat.le_refl _)).2.2.2⟩
  · rintro ⟨kept, key, whole⟩
    exact Membership.open_suffix (s := both s) gen kept key (by decide : 3 ∈ liveGen.members) whole

/-- Contrast the actual four-packet suffix with identical voter losses.
Even allowing a different majority within this genesis cannot produce
a present quorum on the readable branch. -/
theorem thirdRestart :
    let s := partialState row boundary b suffix
    let ps := sent row boundary b suffix
    Steps HistoryA.hash [] s (both s) ∧ ¬ DirectCut (both s) 2 18 22 ps 18 ∧
    ∃ t, Steps HistoryA.hash [] s t ∧ Steps HistoryA.hash [] t (both t) ∧
      history (both t) = history (both s) ∧ Membership.Whole (both t) 3 2 18 22 ∧
      DirectCut (both t) 2 18 22 ps 18 ∧ HistoryA.votes 3 = false ∧
      (∀ q, ¬ RepeatedFence.Input HistoryA.hash [] (both t) 2 q 22) ∧
      ∀ A, Quorum liveGen.members A → ¬ ∀ j ∈ liveGen.members, A j = true → (both t).Present j 2 := by
  intro s ps
  obtain ⟨t, more, losses, same, missing, direct, _⟩ :=
    RecoveryLoss.catchup row boundary b suffix (start := 18) (packets := ps) (.inl rfl)
  have gen : t.gen 2 = some liveGen := more.keeps_genesis rfl
  have whole := ((thirdOnly gen (by decide : 18 < 22)).mp direct.2).2.2
  exact ⟨(RecoveryLoss.doubleLoss (D := List R) row boundary b suffix).1, missing,
    t, more, losses, same, whole, direct, rfl,
    fun _ h => Bool.noConfusion (show true = false from h.left.2),
    fun _ majority => RecoveryLoss.both_no_quorum t majority⟩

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
  refine ⟨path.trans openedPath, opened, ready, ⟨wf, next, line, epoch, key, installed⟩,
    start, ?_⟩
  rw [← partialHistory row boundary b suffix]
  exact kept

open _root_.Logkeeper.RecurringPublication (Reentry reportedPair survivor)
open _root_.Logkeeper.ControlPackets (report «seal»)
open _root_.Logkeeper.HotPublication (nextState Opened)

/-- The four original packets and the exact installed chain are recovered
on the state after the member query, catch-up, trim and predecessor drop. -/
theorem reentry18 (permission : Reclaim.Replacement.Handoff ⟨db,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix numeric root mask base) obj) :
    let s := partialState row boundary b suffix
    ThirdTenure.Input s 22 ∧
    chainTo HistoryA.hash [] (history s) 18 =
      (candidate row boundary b suffix numeric root mask base).ref.chain ∧
    ∃ wf : WriterFaithfulTenure s, wf.writerKey = id ∧
      Reentry HistoryA.hash [] s 2 2 18 22 (sent row boundary b suffix) wf := by
  intro s
  obtain ⟨path, input, ⟨wf, epoch, key⟩, covered, copies⟩ :=
    handoff row boundary b suffix permission received
  have timeline := (PublicationReentry.steps22 row boundary b suffix).trans path
  obtain ⟨verified, _, later⟩ :=
    received.checkpoint HistoryA.inj (PublicationReentry.reachable18 row boundary b suffix)
      (PublicationReentry.installed18 row boundary b suffix) timeline
  have agree := later 18 (Nat.le_refl _) (by
    intro loss lost
    change none = some loss at lost
    cases lost)
  have floors := (_root_.Logkeeper.RecurringPublication.copies_iff HistoryA.inj
    (ThirdTenure.roundInput input) (by decide : 18 < 22)).mp copies
  exact ⟨input, (chainTo_congr HistoryA.hash [] agree).trans verified.1, wf, key,
    ThirdTenure.roundInput input, Nat.le_of_eq (epoch.trans input.version.symm),
    covered, by decide, partition row boundary b suffix, floors.1, floors.2⟩

/-- Even with no tables or punctures, the ordinary RTDB plan needs
distinct positions for publication and cover. A one-packet keeper suffix
cannot by itself witness that register protocol. -/
theorem coverDistance (p : RootPublication.Plan) (ordered : p.id.through ≤ p.start)
    (closed : p.closed = true) :
    p.id.through + 2 ≤ p.endAt ∧
    (p.endAt = p.id.through + 2 ↔
      p.start = p.id.through ∧ p.tables = [] ∧ p.punctures = []) := by
  have clear := (RootPublication.covered_iff p ordered).mp closed
  unfold RootPublication.Plan.endAt RootPublication.Plan.publishAt
  rw [clear]
  change p.id.through + 2 ≤ p.start + p.tables.length + 1 + p.punctures.length + 1 ∧
    (p.start + p.tables.length + 1 + p.punctures.length + 1 = p.id.through + 2 ↔ _)
  have tables : p.tables.length = 0 ↔ p.tables = [] := by simp
  have punctures : p.punctures.length = 0 ↔ p.punctures = [] := by simp
  rw [← tables, ← punctures]
  omega

theorem cover24 (digest : Nat) :
    let plan : RootPublication.Plan := ⟨⟨24, digest⟩, 3, 24, [], [], none⟩
    plan.closed = true ∧ plan.publishAt = 25 ∧ plan.endAt = 26 ∧
    ∀ p : RootPublication.Plan, p.id.through = 24 → p.id.through ≤ p.start →
      p.closed = true → ¬ p.endAt ≤ 25 := by
  intro plan
  refine ⟨(RootPublication.covered_iff plan (Nat.le_refl 24)).mpr rfl, rfl, rfl, ?_⟩
  intro p cut ordered closed
  have bound := (coverDistance p ordered closed).1
  omega

/-- A longer, distinct schedule than moving the reader floor to 20 at
head 24. Publication at 24 covers the full seal at 22. The third member
of segment three accepts 23 and 24 before dispatch, while 25 remains
on the original pair. No application decision or release follows from
these arbitrary record values or from the keeper opening. -/
theorem repeated (scope : Nat → Core.Incarnation)
    (permission : Reclaim.Replacement.Handoff ⟨scope numeric,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (candidate row boundary b suffix numeric root mask base) obj)
    (first data tail : R) (bytes : V) (mark lower : Nat) (named : hash bytes ≠ noRoot)
    (valid : (nextRequest HistoryA.hash []
      (ThirdTenure.installed (partialState row boundary b suffix) 22)
      3 22 first data numeric (hash bytes) mark lower).Checked policy) :
    let s := partialState row boundary b suffix
    let v := ThirdTenure.installed s 22
    let cut := reportedPair v 3 22 first data
    let tip := report cut 3 24 tail HistoryA.votes
    let u := survivor tip 2 3 22
    let final := nextState u 3 3 4 25 49 4 4
    ∃ wf : WriterFaithfulTenure s, wf.writerKey = id ∧
      Advanced HistoryA.hash [] s 2 2 18 22 (sent row boundary b suffix) wf
        3 49 3 3 3 first data tail disk policy hash noRoot
        (candidate row boundary b suffix numeric root mask base) obj bytes mark lower ∧
      Opened HistoryA.hash [] final 3 4 25 4 4 ∧
      (∃ next, TenureHistorySteps HistoryA.hash [] s wf final next ∧
        next.epochOf 4 = 4 ∧ next.writerKey = id) ∧
      ∀ z, Steps HistoryA.hash [] final z →
        Agree (history z) (history s) 22 ∧ history z 23 = first ∧ history z 24 = data ∧
        history z 25 = tail ∧ (∀ f ∈ cut.facts, f ∈ z.facts) ∧
        ∃ packet, PacketRun.Holds [«seal» HistoryA.hash [] cut 3 24 tail] 25 packet := by
  intro s v cut tip u final
  obtain ⟨input, chain, wf, key, start⟩ := reentry18 row boundary b suffix permission received
  have actual := advance (T := 3) start (q' := 3) HistoryA.inj 49 3 3 first data tail
    input.fresh input.absent input.unused (by rw [input.version]; decide)
    (by decide) (by decide) rfl received rfl chain bytes mark lower named valid
  refine ⟨wf, key, actual, ?_⟩
  obtain ⟨_, _, log⟩ := actual
  unfold _root_.Logkeeper.RecurringPublication.Advanced at log
  obtain ⟨_, _, _, _, _, _, _, at23, at24, at25, _, kept,
    mid, path, sameKey, _, _, again⟩ := log
  obtain ⟨opened, _, ⟨next, more, epoch, encoding⟩, inherited⟩ :=
    again 4 49 4 4 rfl rfl (show 4 ∉ [3,2,1] by decide)
      (show 3 < _root_.Logkeeper.HeadAnnex.lastVersion by decide)
  refine ⟨opened, ⟨next, path.trans more, epoch, encoding.trans (sameKey.trans key)⟩, ?_⟩
  intro z later
  obtain ⟨priorHistory, _, _, facts⟩ := kept z (more.steps.trans later)
  obtain ⟨same, packet⟩ := inherited z later
  exact ⟨priorHistory, (same 23 (by decide) (by decide)).trans at23,
    (same 24 (by decide) (by decide)).trans at24, (same 25 (by decide) (by decide)).trans at25,
    facts, packet 25 (by decide) (by decide)⟩

end

open Compose
open Compose.SuccessorClaim.RegisterHistory (secondTurn thirdTurn lineage)
open MultiRoot.Advance (suffix state written rows transfer_iff)

set_option maxRecDepth 16384 in
set_option maxHeartbeats 500000 in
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
  have «scoped» : Reclaim.Replacement.Handoff ⟨scope r.material.db,18⟩ 11 18 22 := by
    rw [bound]
    exact permission
  obtain ⟨opened, _, ready, _⟩ :=
    reopen r.row r.first r.data tail (numeric := r.material.db)
      (root := r.material.digest (written r codec mark)) (mask := min mark 18)
      (base := r.material.maskingBase) scope «scoped» transfer
  have turn := (lineage before head version).2.1
  refine ⟨path, input, covers, opened, ready, ?_, rfl,
    ThirdTenure.claim (db := r.gates.db) input live follower ticket
      (thirdTurn before) delivery turn.observed delivered⟩
  refine Eq.trans ?_ journal.symm
  apply List.map_congr_left
  intro i mem
  have inherited := (ThirdTenure.anchor input (by decide : 18 < 22)).2.2.2
    (i+1) (List.mem_range.mp mem)
  exact inherited.trans (congrFun (partialHistory r.row r.first r.data tail) (i+1))

end RTDB.System.Multi.RepairedReentry
