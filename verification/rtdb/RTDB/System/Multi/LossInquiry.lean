import RTDB.System.Multi.CutReplacement
import RTDB.System.Multi.RepairedReentry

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

end
end RTDB.System.Multi.LossInquiry
