import RTDB.Log.Contract
import Logkeeper.Ideal.Membership
import RTDB.System.Multi.CheckpointCuts
import RTDB.System.Multi.PhysicalRetirement
import RTDB.System.Multi.PublicationReentry

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveryLoss

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.ControlPackets (accept)
open _root_.Logkeeper.Ideal.Membership
open SuccessorRun (controlState liveGen)
open PhysicalRetirement (repair18 repair_steps)
open RecoveredImage (DirectCut PacketCut)
open ThirdTenure (Keeper)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R D : Type}

def wipe (s : Keeper R) (k : Nat) : Keeper R :=
  { s with
    gone := fun j i => if j = k ∧ i = 2 then true else s.gone j i
    now := s.now + 1 }

def both (s : Keeper R) := wipe (wipe s 1) 2

/-- The nonempty suffix can be read from one slot when no present
tip holder trimmed beyond its first position. Packet alignment remains
independent, including for a reader with the full storage interval. -/
theorem direct_iff {s : Keeper R} {g : Genesis Nat Nat} {segment start floor tip : Nat}
    {packets : List (BatchSeal D)} (gen : s.gen segment = some g) (nonempty : floor < tip)
    (trim : ∀ j ∈ g.members, s.Present j segment → tip ≤ s.acc j segment → s.trimBase j segment ≤ floor + 1) :
    DirectCut s segment start tip packets floor ↔ PacketCut start packets floor ∧
      s.dropped segment = false ∧ KeyOpenable s segment ∧
      ∃ j ∈ g.members, Whole s j segment floor tip :=
  and_congr Iff.rfl (suffix_iff gen nonempty trim)

/-- Exact for a direct cut backed by an original voter. A repaired
nonvoter can supply DirectCut alone even when this test fails. -/
theorem voterCut {s : Keeper R} {g : Genesis Nat Nat} {segment start floor tip : Nat}
    {packets : List (BatchSeal D)} {f : Fact Nat}
    (reach : Reachable HistoryA.hash [] s) (gen : s.gen segment = some g)
    (recorded : f ∈ s.facts) (writer : f.src = .writer) (seg : f.seg = segment)
    (pos : f.pos = tip) (kept : s.dropped segment = false) (key : KeyOpenable s segment) :
    ((∃ j ∈ g.members, f.A j = true ∧ Whole s j segment floor tip) ∧
      DirectCut s segment start tip packets floor) ↔
    ∃ j ∈ g.members, f.A j = true ∧ s.gone j segment = false ∧
      s.trimBase j segment ≤ floor + 1 ∧ PacketCut start packets floor := by
  rw [← committed_source_iff (floor := floor) HistoryA.inj reach gen recorded writer seg pos
    (fun _ => PacketCut start packets floor)]
  constructor
  · rintro ⟨⟨j, member, yes, whole⟩, direct⟩
    exact ⟨j, member, yes, whole, direct.1⟩
  · rintro ⟨j, member, yes, whole, cut⟩
    exact ⟨⟨j, member, yes, whole⟩, cut, open_suffix gen kept key member whole⟩

/-- The selected transfer and its uninterrupted installation record.
The old writer fact keeps its own time and voting set. The successor
starts at n+1 and supplies no stored copy of the preceding interval. -/
structure DurableHandoff (s : Keeper R) (n : Nat) (t : Keeper R) : Prop where
  initial : ThirdTenure.Input s n
  continuation : Steps HistoryA.hash [] (ThirdTenure.installed s n) t
  sameInstallations : t.installed = (ThirdTenure.installed s n).installed
  reached : Reachable HistoryA.hash [] t
  priorGen : t.gen 2 = some liveGen
  nextGen : t.gen 3 = some (Successor.genesis 3 n 49)
  committed : ∀ p, Committed t 2 p ↔ p ≤ n
  agreement : Agree (history t) (history s) n
  frontier : n ≤ t.frontier
  facts : ∀ f ∈ s.facts, f ∈ t.facts
  ack : ∃ f ∈ s.facts, f.src = .writer ∧ f.seg = 2 ∧ f.pos = n ∧
    f ∈ t.facts ∧ Quorum liveGen.members f.A
  lift : ∀ old : WriterFaithfulTenure s, old.writerKey = id →
    (∀ i time, s.installed i = some time → old.epochOf i < 3) →
    ∃ mid wf, TenureHistorySteps HistoryA.hash [] s old (ThirdTenure.installed s n) mid ∧
      TenureHistorySteps HistoryA.hash [] (ThirdTenure.installed s n) mid t wf ∧
      wf.writerKey = id ∧ wf.epochOf 3 = 3 ∧ wf.opener 3 = some 3 ∧ wf.ownerOf 3 = 3

theorem DurableHandoff.tenure {s t : Keeper R} {n : Nat} (h : DurableHandoff s n t) :
    ∃ old wf, TenureHistorySteps HistoryA.hash [] s old t wf ∧
      wf.writerKey = id ∧ wf.epochOf 3 = 3 ∧ wf.opener 3 = some 3 ∧ wf.ownerOf 3 = 3 := by
  obtain ⟨old, key, strict⟩ := h.initial.prior
  obtain ⟨_, wf, before, after, props⟩ := h.lift old key strict
  exact ⟨old, wf, before.trans after, props⟩

theorem durableHandoff {s t : Keeper R} {n : Nat} (h : ThirdTenure.Input s n)
    (later : Steps HistoryA.hash [] (ThirdTenure.installed s n) t)
    (same : t.installed = (ThirdTenure.installed s n).installed) :
    DurableHandoff s n t := by
  have start := (ThirdTenure.path h).reachable h.reached
  have gen := ((ThirdTenure.path h).trans later).keeps_genesis h.header
  obtain ⟨committed, _, agreement, bound, facts⟩ := ThirdTenure.predecessor h later
  have next : (ThirdTenure.installed s n).gen 3 = some (Successor.genesis 3 n 49) := rfl
  refine ⟨h, later, same, later.reachable start, gen, later.keeps_genesis next,
    committed, agreement, bound, facts, ?_, ?_⟩
  · obtain ⟨_, f, recorded, writer, seg, pos, _⟩ := h.ack
    obtain ⟨g, _, header, _, _, _, majority, _⟩ :=
      (reachable_inv HistoryA.inj h.reached).facts_ok f recorded
    rw [seg, h.header] at header
    have eq := Option.some.inj header
    subst g
    exact ⟨f, recorded, writer, seg, pos, facts f recorded, majority⟩
  · intro old key strict
    obtain ⟨wf, path, keys, epoch, opener, owner⟩ := ThirdTenure.tenurePath h old key strict
    obtain ⟨final, rest⟩ :=
      TenureHistorySteps.of_same_installations HistoryA.inj start wf later same
    obtain ⟨time, active⟩ := (ThirdTenure.opened h).installed
    exact ⟨wf, final, path, rest, rest.extends.sameWriterKey.trans keys,
      (rest.extends.keepsEpoch 3 time active).trans epoch,
      rest.extends.keepsOpener 3 3 opener, (rest.extends.keepsOwner 3 time active).trans owner⟩

/-- A packet-aligned read of the predecessor uses the original writer
observation. No post-transfer copy inventory or fresh election is needed. -/
theorem DurableHandoff.direct {s t : Keeper R} {n start floor : Nat}
    {packets : List (BatchSeal D)} (h : DurableHandoff s n t)
    (cut : PacketCut start packets floor) (kept : t.dropped 2 = false) (key : KeyOpenable t 2)
    (few : ¬ Quorum liveGen.members (fun j => t.gone j 2 || decide (floor + 1 < t.trimBase j 2))) :
    DirectCut t 2 start n packets floor := by
  obtain ⟨_, _, writer, seg, pos, recorded, majority⟩ := h.ack
  obtain ⟨j, member, yes, alive, trim⟩ :=
    surviving_vote (g := liveGen) (s := t) (S := 2) (floor := floor) majority few
  exact ((voterCut (start := start) (packets := packets) (floor := floor)
    h.reached h.priorGen recorded writer seg pos kept key).mpr ⟨j, member, yes, alive, trim, cut⟩).2

/-- Even reselecting signers from this roster cannot supply a majority. -/
theorem both_no_quorum (s : Keeper R) {A : Nat → Bool} (majority : Quorum liveGen.members A) :
    ¬ ∀ j ∈ liveGen.members, A j = true → (both s).Present j 2 := by
  refine no_present_quorum (g := liveGen) (s := both s) (S := 2) ?_ majority
  have pair : Quorum liveGen.members HistoryA.votes := by unfold Quorum; decide
  refine pair.mono fun j _ yes => ?_
  unfold HistoryA.votes at yes
  rcases of_decide_eq_true yes with rfl | rfl <;> rfl

private theorem losses (s : Keeper R) (gen : s.gen 2 = some liveGen) :
    Steps HistoryA.hash [] s (both s) :=
  (Steps.tail .refl (.wipe s 1 2 liveGen gen)).tail (.wipe _ 2 2 liveGen gen)

variable (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/-- One dispatched trim delivered, with the third member caught up only to
the selected checkpoint. No conclusion about other deliveries follows. -/
def partialState := removeSegment (trimMember (repair18 row boundary b suffix) 1 2 18) 1

private theorem partialFrame :
    let tip := controlState row boundary b suffix 22
    let s := partialState row boundary b suffix
    history s = history tip ∧ s.installed = tip.installed ∧ s.gen = tip.gen := by
  have preserve (t : Keeper R) :
      let u := removeSegment (trimMember t 1 2 18) 1
      history u = history t ∧ u.installed = t.installed ∧ u.gen = t.gen :=
    ⟨rfl, rfl, rfl⟩
  have repair := PhysicalRetirement.repair_frame row boundary b suffix
  have done := preserve (repair18 row boundary b suffix)
  exact ⟨done.1.trans repair.1, done.2.1.trans repair.2.1, done.2.2.trans repair.2.2⟩

private theorem wipeHistory (s : Keeper R) (k : Nat) : history (wipe s k) = history s := rfl

private theorem bothHistory (s : Keeper R) : history (both s) = history s := rfl

private theorem survivorFacts (s : Keeper R) (k : Nat) : s.facts = (wipe s k).facts := rfl

private theorem wipeAck {s : Keeper R} {time : Nat} (k : Nat) (ack : AckedAt s 2 22 time) :
    AckedAt (wipe s k) 2 22 time := ack

/-- Packet alignment is independent of member availability. The same
surviving voter supplies every position of the direct read. -/
theorem single {start : Nat} {packets : List (BatchSeal D)}
    (cut : PacketCut start packets 18) (k : Nat) (member : k ∈ liveGen.members) :
    let s := partialState row boundary b suffix
    let t := wipe s k
    Step HistoryA.hash [] s t ∧ history t = history (controlState row boundary b suffix 22) ∧
    (∃ j ∈ liveGen.members, ∀ p, 18 < p → p ≤ 22 → MemberHolds t j 2 p) ∧
    DirectCut t 2 start 22 packets 18 ∧ (k ≠ 3 → ¬ ThirdTenure.Input t 22) := by
  intro s t
  have few : ¬ Quorum liveGen.members (fun j => t.gone j 2) := by
    change k ∈ [1,2,3] at member
    simp at member
    unfold Quorum
    rcases member with rfl | rfl | rfl <;>
      exact (by decide : ¬ 3 < 2 * 1)
  have pair : Quorum liveGen.members HistoryA.votes := by unfold Quorum; decide
  obtain ⟨j, hj, _, whole⟩ := surviving_copy (g := liveGen) (s := t) (S := 2)
    (floor := 18) (tip := 22) pair few (by
      intro i _ yes
      unfold HistoryA.votes at yes
      rcases of_decide_eq_true yes with rfl | rfl
      · exact ⟨rfl, Nat.le_refl 19, Nat.le_refl 22⟩
      · exact ⟨rfl, (by decide : 7 ≤ 19), Nat.le_refl 22⟩)
  refine ⟨.wipe _ k 2 liveGen rfl,
    (wipeHistory s k).trans (partialFrame row boundary b suffix).1, ⟨j, hj, whole.holds⟩,
    ⟨cut, open_suffix (s := t) (S := 2) (g := liveGen) rfl rfl ⟨2, rfl⟩ hj whole⟩, ?_⟩
  · intro other input
    change k ∈ [1,2,3] at member
    simp at member
    rcases member with rfl | rfl | rfl
    · exact Bool.noConfusion (show true = false from input.left.2)
    · exact Bool.noConfusion (show true = false from input.right.2)
    · exact other rfl

/-- A surviving checkpoint position and a high commit observation are
insufficient. There is no direct suffix even at its first position. -/
theorem doubleLoss :
    let s := partialState row boundary b suffix
    let t := both s
    Steps HistoryA.hash [] s t ∧ history t = history s ∧
    t.cseen 3 2 = 22 ∧ MemberHolds t 3 2 18 ∧
    (∀ p, 18 < p → ¬ SegmentOpenable t 2 p) ∧
    ∀ start (packets : List (BatchSeal D)), ¬ DirectCut t 2 start 22 packets 18 := by
  intro s t
  have missing : ∀ p, 18 < p → ¬ SegmentOpenable t 2 p := by
    rintro p lo ⟨_, _, g, hg, j, hj, _, alive, _, hi⟩
    have same : liveGen = g := Option.some.inj hg
    subst g
    change j ∈ [1,2,3] at hj
    simp at hj
    rcases hj with rfl | rfl | rfl
    · exact Bool.noConfusion (show true = false from alive)
    · exact Bool.noConfusion (show true = false from alive)
    · exact Nat.not_lt_of_ge (show p ≤ 18 from hi) lo
  have reported (u : Keeper R) (known : u.cseen 3 2 = 22) :
      (both (removeSegment (trimMember u 1 2 18) 1)).cseen 3 2 = 22 := known
  exact ⟨losses s rfl, bothHistory s, reported (repair18 row boundary b suffix)
      (PhysicalRetirement.repair_observed row boundary b suffix),
    ⟨rfl, rfl, (by decide : 7 ≤ 18), Nat.le_refl 18⟩,
    missing, fun _ _ direct => missing 19 (by decide) (direct.2 19 (by decide) (by decide))⟩

/-- The second wipe changes neither the writer observation nor the key.
Member three still reports 22 but cannot supply position 19. -/
theorem reportedGap :
    let s := partialState row boundary b suffix
    let u := wipe s 1
    let t := both s
    Step HistoryA.hash [] u t ∧ u.facts = t.facts ∧
    (∃ time, AckedAt u 2 22 time ∧ AckedAt t 2 22 time) ∧
    t.cseen 3 2 = 22 ∧ t.dropped 2 = false ∧ KeyOpenable t 2 ∧
    SegmentOpenable u 2 19 ∧ ¬ SegmentOpenable t 2 19 := by
  intro s u t
  let time := (controlState row boundary b suffix 21).now + 3
  have ack : AckedAt u 2 22 time :=
    ⟨⟨2, 22, HistoryA.votes, time, .writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩
  have before := single row boundary b suffix (start := 18) (packets := ([] : List (BatchSeal Nat)))
    (.inl rfl) 1 (by decide)
  have after := doubleLoss (D := Nat) row boundary b suffix
  exact ⟨.wipe u 2 2 liveGen rfl, survivorFacts u 2, ⟨time, ack, wipeAck 2 ack⟩, after.2.2.1, rfl, ⟨2, rfl⟩,
    before.2.2.2.1.2 19 (by decide) (by decide), after.2.2.2.2.1 19 (by decide)⟩

/-- Same losses, different delivery prefix. Recompute the witnesses after
the four accepts. The surviving copy still cannot stand in for voter one. -/
theorem catchup {start : Nat} {packets : List (BatchSeal D)}
    (cut : PacketCut start packets 18) :
    let s := partialState row boundary b suffix
    ∃ t, Steps HistoryA.hash [] s t ∧ Steps HistoryA.hash [] t (both t) ∧
      history (both t) = history (both s) ∧
      ¬ DirectCut (both s) 2 start 22 packets 18 ∧
      DirectCut (both t) 2 start 22 packets 18 ∧ ¬ ThirdTenure.Input (both t) 22 := by
  intro s
  have run : Steps HistoryA.hash [] s s := .refl
  have a := run.tail (.accept _ 3 2 2 19 (s.log 2 19) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 19 ≤ 22) rfl)
  have b20 := a.tail (.accept _ 3 2 2 20 (s.log 2 20) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 20 ≤ 22) rfl)
  have c := b20.tail (.accept _ 3 2 2 21 (s.log 2 21) liveGen rfl (by decide) rfl
    ⟨rfl, rfl⟩ rfl rfl (by decide : 21 ≤ 22) rfl)
  let t := accept (accept (accept (accept s 2 3 19) 2 3 20) 2 3 21) 2 3 22
  have path : Steps HistoryA.hash [] s t :=
    c.tail (.accept _ 3 2 2 22 (s.log 2 22) liveGen rfl (by decide) rfl
      ⟨rfl, rfl⟩ rfl rfl (by decide : 22 ≤ 22) rfl)
  have third : Whole (both t) 3 2 18 22 :=
    ⟨⟨rfl, rfl⟩, (by decide : 7 ≤ 19), Nat.le_refl 22⟩
  have preserved (a : Keeper R) :
      history (both (accept (accept (accept (accept a 2 3 19) 2 3 20) 2 3 21) 2 3 22)) =
        history (both a) := rfl
  refine ⟨t, path, losses t rfl, preserved s,
    (doubleLoss (D := D) row boundary b suffix).2.2.2.2.2 start packets,
    ⟨cut, open_suffix (g := liveGen) (s := both t) (S := 2) (k := 3)
      rfl rfl ⟨2, rfl⟩ (by decide) third⟩, ?_⟩
  intro input
  have pair : Quorum liveGen.members HistoryA.votes := by unfold Quorum; decide
  apply both_no_quorum t pair
  intro j _ yes
  unfold HistoryA.votes at yes
  rcases of_decide_eq_true yes with rfl | rfl
  · exact input.left
  · exact input.right

/-- The deployed retirement projects this entire path.
No second decomposition into repair and trim steps is required. -/
theorem inputAfter (path : Steps HistoryA.hash [] (controlState row boundary b suffix 22)
    (partialState row boundary b suffix)) :
    ThirdTenure.Input (partialState row boundary b suffix) 22 := by
  let s := partialState row boundary b suffix
  have same := partialFrame row boundary b suffix
  have prior := PublicationReentry.tenureAt row boundary b suffix 22 (t := s) same.2.1 same.2.2
  have reached := (PublicationReentry.steps22 row boundary b suffix).reachable
    (PublicationReentry.reachable18 row boundary b suffix)
  refine ⟨path.reachable reached, rfl, rfl, rfl, rfl, rfl, ?_, rfl, ⟨rfl, rfl⟩,
    ⟨rfl, rfl⟩, rfl, rfl, rfl, rfl, show 3 ∉ [2,1] by decide,
    prior⟩
  · let time := (controlState row boundary b suffix 21).now + 3
    exact ⟨time, ⟨2, 22, HistoryA.votes, time, .writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩

/-- Derive the new invocation on the actual repaired and retired keeper.
The caller supplies the trim and Drop edges, including their release and
transfer obligations. Only installation and genesis index the old tenure. -/
theorem input (retired : Steps HistoryA.hash [] (repair18 row boundary b suffix)
    (partialState row boundary b suffix)) :
    ThirdTenure.Input (partialState row boundary b suffix) 22 := by
  exact inputAfter row boundary b suffix ((repair_steps row boundary b suffix).trans retired)

private theorem nonvoter {s : Keeper R} (h : ThirdTenure.Input s 22) :
    Step HistoryA.hash [] s (wipe s 3) ∧ ThirdTenure.Input (wipe s 3) 22 := by
  have loss : Step HistoryA.hash [] s (wipe s 3) := .wipe _ 3 2 liveGen h.header
  obtain ⟨wf, key, prior⟩ := h.prior
  exact ⟨loss, ⟨(Steps.tail .refl loss).reachable h.reached, h.hot, h.version, h.header, h.tip,
    h.counted, h.ack, h.free, h.left, h.right, h.first, h.second, h.fresh, h.absent,
    h.unused, ThirdTenure.retain (t := wipe s 3) wf rfl rfl, key, prior⟩⟩

/-- The nonvoter loss preserves both fence responses and leaves the next
segment ready at the exact same acknowledged predecessor. -/
theorem reentry (retired : Steps HistoryA.hash [] (repair18 row boundary b suffix)
    (partialState row boundary b suffix)) :
    let s := partialState row boundary b suffix
    let t := wipe s 3
    let v := ThirdTenure.installed t 22
    Step HistoryA.hash [] s t ∧ ThirdTenure.Input t 22 ∧
    Steps HistoryA.hash [] t v ∧
    _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] v 2 3 22 3 3 ∧
    ThirdTenure.Synchronized v 22 22 := by
  intro s t v
  have h := input row boundary b suffix retired
  obtain ⟨loss, next⟩ := nonvoter h
  exact ⟨loss, next, ThirdTenure.path next, ThirdTenure.opened next, ThirdTenure.initial next⟩

open _root_.Logkeeper.ControlPackets (report)

/-- After the two successor reports, wipe the first old voter. The old
suffix still opens on the same path that lost the selected fence pair. -/
theorem afterPair (retired : Steps HistoryA.hash [] (repair18 row boundary b suffix)
    (partialState row boundary b suffix)) (first data : R)
    {start : Nat} {packets : List (BatchSeal D)} (cut : PacketCut start packets 18) :
    let s := partialState row boundary b suffix
    let u := ThirdTenure.installed s 22
    let t := wipe (report (report u 3 22 first HistoryA.votes) 3 23 data HistoryA.votes) 1
    DurableHandoff s 22 t ∧ DirectCut t 2 start 22 packets 18 ∧
      history t 23 = first ∧ history t 24 = data ∧
      ∀ q, ¬ RepeatedFence.Input HistoryA.hash [] t 2 q 22 := by
  intro s u t
  have h := input row boundary b suffix retired
  obtain ⟨one, ready, _, _, _, at23⟩ := ThirdTenure.packet (ThirdTenure.initial h) first (by decide)
  obtain ⟨two, _, _, _, _, at24⟩ := ThirdTenure.packet ready data (by decide)
  have path : Steps HistoryA.hash [] u t :=
    (one.trans two).tail (.wipe _ 1 2 liveGen rfl)
  have handoff := durableHandoff h path rfl
  refine ⟨handoff, handoff.direct cut rfl ⟨2, rfl⟩ ?_, ?_, at24, ?_⟩
  · exact (by decide : ¬ 3 < 2 * 1)
  · exact at23
  · intro q round
    exact Bool.noConfusion (show true = false from round.left.2)

end
end RTDB.System.Multi.RecoveryLoss
