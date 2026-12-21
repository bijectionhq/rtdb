import Logkeeper.RecurringPublication
import RTDB.System.Multi.HistoryReclamation

set_option autoImplicit false

namespace RTDB.System.Multi.HistoryReclamation

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.WalRestart
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RecoveredImage HistoryA

noncomputable section

set_option maxRecDepth 16384
set_option maxHeartbeats 4000000

variable {B V A : Type}

/-- The target of the first replacement on the split customer path.
The incoming path in afterElection is essential: this expression alone
does not certify a successful election. -/
def elected (row : Nat → B) (boundary payload : B) :=
  _root_.Logkeeper.RecurringPublication.reportedPair
    (_root_.Logkeeper.HotPublication.nextState (Split.states row 13) 1 2 2 3 2 2 2)
    2 3 boundary payload

/-- Only slots one and two were created for segment one. The second keeps
serving the checkpoint end during the first crash. The second restart
leaves the successor segment and both post-cut records untouched. -/
def Retired (start : Sys Nat Nat B Nat) : Prop :=
  let one := trimMember start 1 1 3
  let boot := reopened one 1 1 0
  let two := trimMember boot 2 1 3
  let last := reopened two 2 1 0
  Step HistoryA.hash [] start one ∧ Step HistoryA.hash [] one boot ∧
  ¬ MemberHolds boot 1 1 3 ∧ SegmentOpenable boot 1 3 ∧
  Step HistoryA.hash [] boot two ∧ Step HistoryA.hash [] two last ∧
  history last = history start ∧ CheckpointCovers HistoryA.hash [] last 3 ∧
  (∀ p, p ≤ 3 → ¬ SegmentOpenable last 1 p) ∧
  (∀ p, SegmentOpenable last 2 p ↔ SegmentOpenable start 2 p) ∧
  (∀ p, 3 < p → p ≤ 5 → SegmentOpenable last 2 p)

private theorem installedEvidence {u : Sys Nat Nat B Nat} {cp : Checkpoint (List B) B}
    (verified : cp.Verified HistoryA.hash [] u) :
    cp.evidence.Installed HistoryA.hash [] u cp.through cp.chain := by
  rcases cp with ⟨p, chain, records, evidence⟩
  cases evidence with
  | committed seg batch =>
    obtain ⟨_, last, committed, digest, signed, kept⟩ := verified
    change batch.last = p at last
    change batch.chain = chain at digest
    subst p
    subst chain
    exact .writer seg batch signed committed kept
  | sealed seg =>
    obtain ⟨_, sr, present, last, digest⟩ := verified
    change sr.E = p at last
    subst p
    change chainTo HistoryA.hash [] (u.log seg) sr.E = chain at digest
    subst chain
    exact .fence seg sr present

theorem afterElection (row : Nat → B) (boundary payload : B) {src : Source B V A}
    {store : Store A (List B)} {s : Image A} {ref : RootRef Nat (List B)}
    (pub : Published (Split.line row) src store 13 3 s ref)
    (binding : Binding store) (read : Opened store ref)
    (placement : Nat → Nat → List B → Core.ObjectName)
    (path : Steps HistoryA.hash [] (Split.states row 13) (elected row boundary payload)) :
    Retired (elected row boundary payload) ∧ Post (Split.line row) src store 13 3 s ref := by
  classical
  let start := elected row boundary payload
  let one := trimMember start 1 1 3
  let boot := reopened one 1 1 0
  let two := trimMember boot 2 1 3
  let last := reopened two 2 1 0
  have release := ReaderRelease.winner pub binding read placement (by decide : 2 < 3) (by decide : 3 ≤ 5)
  have reach := ((Split.line row).prefixAt 13).rooted.syncTrace.reachable
  have keep : pub.cp.evidence.Retained start pub.cp.through := by
    unfold Evidence.Retained
    cases pub.cp.evidence with
    | sealed => trivial
    | committed seg batch =>
      intro loss lost
      change none = some loss at lost
      contradiction
  have installed := installed_later HistoryA.inj reach (installedEvidence pub.verified) path keep
  have current : pub.cp.Verified HistoryA.hash [] start :=
    ⟨pub.verified.1, (verified_cut HistoryA.inj (path.reachable reach) installed).2⟩
  obtain ⟨first, reboot, same, verified, gone, _, _, untouched⟩ :=
    _root_.Logkeeper.HistoryReclamation.interrupted
      (k := 1) (S := 1) (note := 0) (g := genesis) current
      (Nat.le_of_eq pub.through.symm) (Nat.le_of_eq release.handoff.releasedBound.symm)
      rfl (by decide) ⟨rfl, rfl⟩ (Nat.le_refl 3) (by decide : 1 ≤ 4) (Nat.zero_le _)
  have late : SegmentOpenable boot 1 3 :=
    ⟨rfl, ⟨1, rfl⟩, genesis, rfl, 2, by decide, rfl, rfl, (by decide : 1 ≤ 3),
      Nat.le_refl 3⟩
  obtain ⟨second, restart, again, verifiedLast, goneTwo, others, _, intact⟩ :=
    _root_.Logkeeper.HistoryReclamation.interrupted
      (k := 2) (S := 1) (note := 0) (g := genesis) verified
      (Nat.le_of_eq pub.through.symm) (Nat.le_of_eq release.handoff.releasedBound.symm)
      rfl (by decide) ⟨rfl, rfl⟩ (Nat.le_refl 3) (by decide : 1 ≤ 4) (Nat.zero_le _)
  have tail : Steps HistoryA.hash [] start last :=
    (((Steps.tail Steps.refl first).tail reboot).tail second).tail restart
  have covered := CheckpointCovers.of_verified HistoryA.inj ((path.trans tail).reachable reach)
    verifiedLast (Nat.le_of_eq pub.through.symm)
  have preserved (p : Nat) : SegmentOpenable last 2 p ↔ SegmentOpenable start 2 p :=
    (intact 2 (by decide) p).trans (untouched 2 (by decide) p)
  refine ⟨⟨first, reboot, gone 3 (Nat.le_refl _), late, second, restart,
    again.trans same, covered, ?_, preserved, ?_⟩, reclaim pub binding read release⟩
  · rintro p below ⟨_, _, g, hg, j, hj, held⟩
    have known : last.gen 1 = some genesis := rfl
    have equal := Option.some.inj (hg.symm.trans known)
    subst g
    change j ∈ [1, 2, 3] at hj
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hj
    rcases hj with rfl | rfl | rfl
    · exact gone p below ((others 1 (by decide) p).mp held)
    · exact goneTwo p below held
    · have missing : last.created 3 1 = false := rfl
      exact nomatch (missing.symm.trans held.1)
  · intro p low high
    apply (preserved p).mpr
    exact ⟨rfl, ⟨2, rfl⟩, Successor.genesis 2 3 2, rfl, 1, by decide,
      rfl, rfl, Nat.succ_le_of_lt low, high⟩

end
end RTDB.System.Multi.HistoryReclamation
