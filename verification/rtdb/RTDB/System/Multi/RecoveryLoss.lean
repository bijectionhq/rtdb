import RTDB.System.Multi.CheckpointCuts
import RTDB.System.Multi.PhysicalRetirement
import RTDB.System.Multi.PublicationReentry

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveryLoss

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.ControlPackets (accept)
open SuccessorRun (controlState liveGen)
open PhysicalRetirement (repair18 repair_steps)
open RecoveredImage (DirectCut PacketCut)
open ThirdTenure (Keeper)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R D : Type}

def wipe (s : Keeper R) (k : Nat) : Keeper R :=
  { s with
    gone := fun j i => if j = k ∧ i = 2 then true else s.gone j i
    now := s.now + 1 }

def both (s : Keeper R) := wipe (wipe s 1) 2

private theorem losses (s : Keeper R) (gen : s.gen 2 = some liveGen) :
    Steps HistoryA.hash [] s (both s) :=
  (Steps.tail .refl (.wipe s 1 2 liveGen gen)).tail (.wipe _ 2 2 liveGen gen)

variable (row : Nat → R) (boundary b : R) (suffix : Nat → R)

/-- One dispatched trim delivered, with the third member caught up only to
the selected checkpoint. No conclusion about other deliveries follows. -/
def partialState := removeSegment (trimMember (repair18 row boundary b suffix) 1 2 18) 1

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
  have held : ∃ j ∈ liveGen.members, ∀ p, 18 < p → p ≤ 22 → MemberHolds t j 2 p := by
    by_cases first : k = 1
    · subst k
      exact ⟨2, by decide, fun _ lo hi => ⟨rfl, rfl, Nat.le_trans (by decide : 7 ≤ 19) lo, hi⟩⟩
    · refine ⟨1, by decide, fun p lo hi => ⟨rfl, ?_, lo, hi⟩⟩
      change (if 1 = k ∧ (2 : Nat) = 2 then true else false) = false
      rw [if_neg (fun h => first h.1.symm)]
  refine ⟨.wipe _ k 2 liveGen rfl, rfl, held, ⟨cut, ?_⟩, ?_⟩
  · obtain ⟨j, hj, source⟩ := held
    exact fun p lo hi => ⟨rfl, ⟨2, rfl⟩, liveGen, rfl, j, hj, source p lo hi⟩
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
  exact ⟨losses s rfl, rfl, rfl, ⟨rfl, rfl, (by decide : 7 ≤ 18), Nat.le_refl 18⟩,
    missing, fun _ _ direct => missing 19 (by decide) (direct.2 19 (by decide) (by decide))⟩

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
  refine ⟨t, path, losses t rfl, rfl,
    (doubleLoss (D := D) row boundary b suffix).2.2.2.2.2 start packets, ⟨cut, ?_⟩, ?_⟩
  · exact fun _ lo hi => ⟨rfl, ⟨2, rfl⟩, liveGen, rfl, 3, by decide, rfl, rfl,
      Nat.le_trans (by decide : 7 ≤ 19) lo, hi⟩
  · exact fun input => Bool.noConfusion (show true = false from input.left.2)

/-- Derive the new invocation on the actual repaired and retired keeper.
The caller supplies the trim and Drop edges, including their release and
transfer obligations. Only installation and genesis index the old tenure. -/
theorem input (retired : Steps HistoryA.hash [] (repair18 row boundary b suffix)
    (partialState row boundary b suffix)) :
    ThirdTenure.Input (partialState row boundary b suffix) 22 := by
  let s := partialState row boundary b suffix
  let old := ((SuccessorRun.line row boundary b suffix).prefixAt 6).tenure
  have reached := (PublicationReentry.steps22 row boundary b suffix).reachable
    (PublicationReentry.reachable18 row boundary b suffix)
  have path := (repair_steps row boundary b suffix).trans retired
  refine ⟨path.reachable reached, rfl, rfl, rfl, rfl, rfl, ?_, rfl, ⟨rfl, rfl⟩,
    ⟨rfl, rfl⟩, rfl, rfl, rfl, rfl, show 3 ∉ [2,1] by decide,
    ThirdTenure.retain (t := s) old rfl rfl, rfl, ?_⟩
  · let time := (controlState row boundary b suffix 21).now + 3
    exact ⟨time, ⟨2, 22, HistoryA.votes, time, .writer⟩, List.mem_cons_self, rfl, rfl, rfl, rfl⟩
  · intro i time active
    change upd (upd (fun _ => none) 1 (some 4)) 2 (some 39) i = some time at active
    by_cases second : i = 2
    · subst i; exact Nat.lt_succ_self 2
    by_cases one : i = 1
    · subst i; exact show 1 < 3 by decide
    simp [upd, second, one] at active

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
  have loss : Step HistoryA.hash [] s t := .wipe _ 3 2 liveGen h.header
  obtain ⟨wf, key, prior⟩ := h.prior
  have next : ThirdTenure.Input t 22 :=
    ⟨(Steps.tail .refl loss).reachable h.reached, h.hot, h.version, h.header, h.tip,
      h.counted, h.ack, h.free, h.left, h.right, h.first, h.second, h.fresh, h.absent,
      h.unused, ThirdTenure.retain (t := t) wf rfl rfl, key, prior⟩
  exact ⟨loss, next, ThirdTenure.path next, ThirdTenure.opened next, ThirdTenure.initial next⟩

end
end RTDB.System.Multi.RecoveryLoss
