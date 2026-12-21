import RTDB.System.Multi.CutReplacement
import RTDB.System.Multi.RepairedReentry
import RTDB.System.Multi.RepeatedFaults

set_option autoImplicit false

namespace RTDB.System.Multi.LossInquiry

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open SuccessorRun (controlState liveGen)
open RecoveryLoss (partialState wipe both single doubleLoss catchup reentry)
open RepairedReentry (sent partition)
open ThirdTenure (Keeper)
open RecoveredImage (DirectCut Delivery Source)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/-- Construct the ideal proof walks for the actual segment slice.
The checkpoint supplies the authentication anchor, independently of access.
Neither the ghost extension nor the existence of this page is network delivery. -/
theorem readablePage {s : Keeper R} {cp : Checkpoint (List R) R}
    {floor target segment : Nat} (reach : Reachable HistoryA.hash [] s)
    (verified : cp.Verified HistoryA.hash [] s) (covers : target ≤ cp.through)
    (bounds : floor ≤ target)
    (read : ∀ p, floor < p → p ≤ target → SegmentOpenable s segment p)
    (matchesLog : ∀ p, floor < p → p ≤ target → SegmentOpenable s segment p →
      s.log segment p = history s p) :
    ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash [] s,
      page.checkpoint = cp ∧ page.after = floor ∧
      page.records = (List.range' (floor+1) (target-floor)).map (s.log segment) ∧
      page.records = (List.range' (floor+1) (target-floor)).map (history s) := by
  let slots := List.range' (floor+1) (target-floor)
  have same : slots.map (s.log segment) = slots.map (history s) := by
    apply List.ext_getElem
    · simp
    intro i left right
    have inside : i < target - floor := by simpa [slots] using left
    unfold slots
    simp only [List.getElem_map, List.getElem_range', Nat.mul_one, Nat.one_mul]
    exact matchesLog (floor+1+i) (by omega) (by omega)
      (read _ (by omega) (by omega))
  refine ⟨⟨cp, verified, floor, slots.map (history s), ?_, ?_⟩, rfl, rfl, same.symm, rfl⟩
  · simp only [slots, List.length_map, List.length_range']
    omega
  · intro i hi
    have inside : i < target - floor := by simpa [slots] using hi
    refine ⟨chainTo HistoryA.hash [] (history s) (floor+i), history s, ?_⟩
    unfold slots
    simp only [List.getElem_map, List.getElem_range', Nat.mul_one, Nat.one_mul,
      show floor + 1 + i = floor + i + 1 by omega]
    have walk := chainTo_eq_extend HistoryA.hash [] (history s) (floor+i+1)
      (cp.through - (floor+i+1))
    rw [Nat.add_sub_of_le (by omega : floor+i+1 ≤ cp.through)] at walk
    exact walk.symm.trans ((reachable_inv HistoryA.inj reach).verified_history verified).1

/-- A direct page requires current custody even when the ideal checkpoint
alone could authenticate an earlier response. -/
def DirectPage (s : Keeper R) (segment floor target : Nat) : Prop :=
  (∀ p, floor < p → p ≤ target → SegmentOpenable s segment p) ∧
  ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash [] s,
    page.checkpoint.through = target ∧ page.after = floor ∧
    page.records = (List.range' (floor+1) (target-floor)).map (s.log segment) ∧
    page.records = (List.range' (floor+1) (target-floor)).map (history s)

theorem sealedPage {s : Keeper R} {segment floor : Nat} {sr : SealRec Nat}
    (reach : Reachable HistoryA.hash [] s) (installed : s.sealed segment = some sr)
    (bounds : floor ≤ sr.E) :
    DirectPage s segment floor sr.E ↔
      ∀ p, floor < p → p ≤ sr.E → SegmentOpenable s segment p := by
  refine ⟨And.left, fun read => ⟨read, ?_⟩⟩
  let cp : Checkpoint (List R) R :=
    ⟨sr.E, chainTo HistoryA.hash [] (s.log segment) sr.E, s.log segment, .sealed segment⟩
  have verified : cp.Verified HistoryA.hash [] s := ⟨rfl, sr, installed, rfl, rfl⟩
  have agree := ((reachable_inv HistoryA.inj reach).history_agree installed).1
  obtain ⟨page, anchor, after, bytes⟩ := readablePage reach verified (Nat.le_refl sr.E)
    bounds read (fun p lo hi _ => (agree p (by omega) hi).symm)
  exact ⟨page, congrArg Checkpoint.through anchor, after, bytes⟩

/-- Separate the external frame and delivery evidence from the keeper
obligations of a direct read. Even a prior delivery cannot certify that
the same read is still available after both voters disappear. -/
theorem direct {V A : Type} {states : Nat → Keeper R} {key : Nat → Nat}
    {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
    {src : Source R V A} {linked : Nat → List (Core.Framed V) → Bool}
    (d : Delivery line src linked 18 22) (t : Nat) (r : Reclaim.State)
    (observed : d.last ≤ t) (floor : r.floor ≤ 18) (applied : 22 ≤ r.head) :
    let s := partialState row boundary b suffix
    let ps := sent row boundary b suffix
    (∀ k ∈ liveGen.members, states t = wipe s k → d.Direct t 2 18 ps r) ∧
    (states t = both s → ¬ d.Direct t 2 18 ps r) := by
  intro s ps
  constructor
  · intro k member atCut
    refine ⟨observed, ?_, ?_, ?_, floor, applied⟩
    · rw [atCut]
      exact partition row boundary b suffix
    · rw [atCut]
      exact fun _ _ _ => rfl
    · rw [atCut]
      exact (single row boundary b suffix (start := 18) (packets := ps)
        (.inl rfl) k member).2.2.2.1
  · intro atCut claimed
    have read := claimed.available
    rw [atCut] at read
    exact (doubleLoss (D := List R) row boundary b suffix).2.2.2.2.2 18 ps read

variable [DecidableEq R] {V : Type} {disk : RootDisk Nat (List R) V}
  {policy : RootPolicy Nat (List R)} {hash : V → List R} {noRoot root : List R}
  {numeric mask base : Nat} {obj : Object Nat (List R) V}

/-- One transfer, one permission and one application history throughout.
The negative branch concerns the selected direct route, not every archive
or an independently retained delivery. -/
theorem ordinary (scope : Nat → Core.Incarnation)
    (permission : Reclaim.Replacement.Handoff ⟨scope numeric, 18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (PublicationReentry.candidate row boundary b suffix numeric root mask base) obj) :
    let tip := controlState row boundary b suffix 22
    let s := partialState row boundary b suffix
    let ps := sent row boundary b suffix
    Steps HistoryA.hash [] tip s ∧ PacketRun HistoryA.hash [] (s.log 2) 18 22 ps ∧
    (∀ k ∈ liveGen.members,
      Steps HistoryA.hash [] tip (wipe s k) ∧ history (wipe s k) = history tip ∧
      CheckpointCovers HistoryA.hash [] (wipe s k) 18 ∧ DirectCut (wipe s k) 2 18 22 ps 18 ∧
      (ThirdTenure.Input (wipe s k) 22 ↔ k = 3)) ∧
    Steps HistoryA.hash [] (wipe s 3) (ThirdTenure.installed (wipe s 3) 22) ∧
    ThirdTenure.Synchronized (ThirdTenure.installed (wipe s 3) 22) 22 22 ∧
    Steps HistoryA.hash [] tip (both s) ∧ history (both s) = history tip ∧
    ¬ DirectCut (both s) 2 18 22 ps 18 ∧
    ∃ t, Steps HistoryA.hash [] s t ∧ Steps HistoryA.hash [] t (both t) ∧
      history (both t) = history (both s) ∧ DirectCut (both t) 2 18 22 ps 18 ∧
      ¬ ThirdTenure.Input (both t) 22 := by
  intro tip s ps
  obtain ⟨_, path, cover, retired, _⟩ :=
    PhysicalRetirement.ordinary_round row boundary b suffix permission received
  obtain ⟨_, ready, opened, _, sync⟩ := reentry row boundary b suffix retired
  obtain ⟨t, more, lost, same, missing, restored, blocked⟩ :=
    catchup row boundary b suffix (start := 18) (packets := ps) (.inl rfl)
  refine ⟨path, partition row boundary b suffix, ?_, opened, sync,
    path.trans (doubleLoss (D := List R) row boundary b suffix).1, rfl, missing, t, more, lost, same, restored, blocked⟩
  intro k member
  obtain ⟨loss, equal, _, available, refuses⟩ :=
    single row boundary b suffix (start := 18) (packets := ps) (.inl rfl) k member
  refine ⟨path.tail loss, equal, cover.step loss, available, ?_, ?_⟩
  · intro h
    by_cases sameVoter : k = 3
    · exact sameVoter
    · exact (refuses sameVoter h).elim
  · rintro rfl
    exact ready

open RepeatedFaults (repair)
open RegisteredTrim (tip24)

set_option maxRecDepth 32768 in
/-- The delayed accept changes direct authenticated access, even though
the old member's report and the entire logical history agree.
Both observations are after loss of the same two old voters. -/
theorem stoppedRead (first data : R) {db : Core.Incarnation}
    (permission : Reclaim.Replacement.Handoff ⟨db,18⟩ 11 18 22)
    (received : Transfer disk policy hash noRoot
      (PublicationReentry.candidate row boundary b suffix numeric root mask base) obj) :
    let t := tip24 row boundary b suffix first data
    let stop := fun i => wipe (repair t i) 2
    history (stop 3) = history (stop 4) ∧ (stop 3).cseen 3 2 = (stop 4).cseen 3 2 ∧
    SegmentOpenable (stop 3) 2 21 ∧ ¬ SegmentOpenable (stop 3) 2 22 ∧
    ∀ i, i ≤ 4 → Steps HistoryA.hash [] t (stop i) ∧ Acked (stop i) 2 22 ∧
      (stop i).cseen 3 2 = 22 ∧
      (∀ A, Quorum liveGen.members A →
        ¬ ∀ j ∈ liveGen.members, A j = true → (stop i).Present j 2) ∧
      ∀ f, f = 18 ∨ f = 20 → (DirectPage (stop i) 2 f 22 ↔ i = 4) := by
  intro t stop
  obtain ⟨_, _, _, _, same, seen, penultimate, missing, _⟩ :=
    RepeatedFaults.separation row boundary b suffix first data permission received
  obtain ⟨_, input, installed, reports, _, loss, stops⟩ :=
    RepeatedFaults.ordinary row boundary b suffix first data permission received
  refine ⟨same, seen, penultimate, missing, ?_⟩
  intro i bound
  obtain ⟨path, _, last, _, _, retained, _, cuts⟩ := stops i bound
  have run : Steps HistoryA.hash [] t (stop i) :=
    ((Steps.tail .refl loss).trans path).tail last
  have reach := ((installed.trans reports).trans run).reachable input.reached
  obtain ⟨_, _, ack, _, _, ⟨sr, seal, tip, _⟩, _, reported, gone, _⟩ := retained
  refine ⟨run, ack, reported, ?_, ?_⟩
  · intro A majority
    refine _root_.Logkeeper.Ideal.Membership.no_present_quorum
      (g := liveGen) (s := stop i) (S := 2) ?_ majority
    have pair : Quorum liveGen.members HistoryA.votes := by unfold Quorum; decide
    refine pair.mono fun j _ yes => ?_
    unfold HistoryA.votes at yes
    rcases of_decide_eq_true yes with rfl | rfl
    · exact gone
    · rfl
  · intro f choice
    obtain ⟨before, after, _⟩ := cuts f choice
    have page := sealedPage reach seal (by omega : f ≤ sr.E)
    rw [tip] at page
    exact page.trans ⟨fun h => after.mp ⟨before.1, h⟩, fun h => (after.mpr h).2⟩

end
end RTDB.System.Multi.LossInquiry
