import RTDB.System.Multi.StaleWriter

set_option autoImplicit false

namespace RTDB.System.Multi.SuccessorTenure

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.HeadAnnex _root_.Logkeeper.HotPublication _root_.Logkeeper.WriterLifecycle
open Writer.Tenure (Grant Matches FreshQuorum)
open SuccessorRun (takeover)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type} (row : Nat → R)

def initial : Grant := ⟨0, 1, 1, 1⟩
def winner : Grant := ⟨0, 2, 2, 2⟩

/-- The same Hot observation, revision and readable record before and
after fencing. The predecessor loses its fresh majority before the CAS. -/
theorem fence_separates :
    let a := HistoryA.untrimmed row 15
    let b := PriorWriter.fenced row
    Matches ((HistoryA.untrimmedLine row).prefixAt 15).tenure initial ∧
    Matches (PriorWriter.fencedPrefix row).tenure initial ∧ a.ver = b.ver ∧
    SegmentOpenable a 1 3 ∧ SegmentOpenable b 1 3 ∧
    FreshQuorum a 1 ∧ ¬ FreshQuorum b 1 := by
  refine ⟨⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, rfl,
    HistoryA.birth_open row (by decide) (by decide), ?_, ?_, ?_⟩
  · obtain ⟨_, _, _, _, opened⟩ := RecoveredA.member row (p := 3) (by decide) (by decide)
    exact opened
  · refine ⟨HistoryA.genesis, HistoryA.votes, rfl, ?_, ?_⟩
    · unfold Quorum
      decide
    · intro k _ h
      unfold HistoryA.votes at h
      rcases of_decide_eq_true h with rfl | rfl <;> exact ⟨⟨rfl, rfl⟩, rfl⟩
  · rintro ⟨g, A, gen, votes, live⟩
    obtain ⟨other, named, quorum, bounds, _⟩ := (RecoveredA.recoverSix row).2.2.1
    have same := Option.some.inj (named.symm.trans gen)
    subst other
    obtain ⟨k, hk, yes, stopped⟩ := quorum_intersect votes quorum
    cases (live k hk yes).2.symm.trans (bounds k hk stopped).1

/-- Use the opening epoch of the actual winning seal. The lease below
comes from conditional publication followed by matching rereads with the
prepared keys. It supplies no control-plane admission or replay result. -/
theorem installed_scope :
    ∃ wf : WriterFaithfulTenure (takeover row),
      TenureHistorySteps HistoryA.hash [] (HistoryA.untrimmed row 15)
        ((HistoryA.untrimmedLine row).prefixAt 15).tenure (takeover row) wf ∧
      Matches wf winner ∧ wf.opener winner.epoch = some winner.segment ∧
      ∃ (prior : Observation Nat) (sent : Record Nat) (core : _root_.Logkeeper.WriterLifecycle.Core (Nat × Nat)),
        prior.record.head = initial.segment ∧ prior.record.version + 1 = winner.epoch ∧
        comparePut prior (sealCandidate prior winner.segment (prior.record.nonce + 1) true) = some sent ∧
        start (some (winner.segment, winner.owner)) (judge sent sent) = some core ∧
        lease sent.version core sent = some ((winner.segment, winner.owner), winner.epoch) := by
  obtain ⟨cert, copies⟩ := (RecoveredA.recoverSix row).2.2
  have fresh : (PriorWriter.fenced row).gen 2 = none := rfl
  have draw : 2 ∉ (PriorWriter.fenced row).drawn := by
    change 2 ∉ ([1] : List Nat)
    decide
  obtain ⟨wf, steps, epoch, opener, owner⟩ := Successor.takeover (T := 2) 58 2 2 HistoryA.inj
    (PriorWriter.reached row) rfl cert copies fresh rfl draw (PriorWriter.wf row) 2 (PriorWriter.strict row)
  have opened := SuccessorRun.opened row
  exact ⟨wf, (_root_.Logkeeper.Composition.HistoryRunSteps.tenureSteps (PriorWriter.history_steps row)).trans steps,
    ⟨opened.hot, rfl, owner, epoch⟩, opener, opened.seated⟩

/-- Compare any earlier seat on the history with the winner.
The new majority is present at installation. No future availability is assumed. -/
theorem fresh_only :
    ∃ wf : WriterFaithfulTenure (takeover row),
      Matches wf winner ∧ FreshQuorum (takeover row) winner.segment ∧
      initial.epoch < winner.epoch ∧
      (∀ {s : Sys Nat Nat R Nat} {ws : WriterFaithfulTenure s} {grant : Grant},
        Reachable HistoryA.hash [] s → TenureHistorySteps HistoryA.hash [] s ws (takeover row) wf →
        Matches ws grant → (takeover row).group = grant.pool →
        FreshQuorum (takeover row) grant.segment → grant = winner) ∧
      ∀ {u}, Steps HistoryA.hash [] (takeover row) u →
        (∀ p, Committed u 1 p → p ≤ 6) ∧ ¬ FreshQuorum u 1 := by
  obtain ⟨wf, steps, current, opener, _⟩ := installed_scope row
  have votes : FreshQuorum (takeover row) winner.segment := by
    refine ⟨Successor.genesis 2 6 58, HistoryA.votes, rfl, ?_, ?_⟩
    · unfold Quorum
      decide
    · intro k _ h
      unfold HistoryA.votes at h
      rcases of_decide_eq_true h with rfl | rfl <;> exact ⟨⟨rfl, rfl⟩, rfl⟩
  have reach := ((HistoryA.untrimmedLine row).prefixAt 15).rooted.syncTrace.reachable
  have succession := Writer.Tenure.succession HistoryA.inj reach steps (fence_separates row).1
    current (show (1 : Nat) ≠ 2 by decide)
  refine ⟨wf, current, votes, succession.2.2.1 opener, ?_,
    HistoryA.retained_exclusivity row steps.steps current.1 rfl⟩
  intro s ws grant earlier past seen pool fresh
  exact Writer.Tenure.exclusive HistoryA.inj earlier (steps.steps.reachable reach) past
    (.refl wf) seen current pool current.2.1 fresh votes

/-- At the actual second singleton, even a later quorum on another
installed segment cannot substitute a different local record.
Delayed old replies cannot form the predecessor's vote set there. -/
theorem successor_binding (boundary b : R) {t : Sys Nat Nat R Nat}
    (run : Steps HistoryA.hash [] (SuccessorRun.throughB row boundary b) t) :
    ¬ _root_.Logkeeper.WriterPipeline.Stale.Delayed HistoryA.hash [] t initial.segment 8 ∧
    ∀ {S i : Nat} {g : Genesis Nat Nat}, t.installed S = some i → t.gen S = some g →
      g.base ≤ 8 → Committed t S 8 →
      S = winner.segment ∧ g.writer = winner.owner ∧ t.log S 8 = b := by
  refine ⟨((StaleWriter.denial row boundary b run).2 8 (by decide)).2.2, ?_⟩
  intro S i g installed gen localPos effective
  obtain ⟨same, owner, record⟩ := Writer.Tenure.unique_append HistoryA.inj
    (SuccessorRun.reachable row boundary b) run (S := 2) (i := 39) (g := SuccessorRun.liveGen)
    rfl installed rfl gen (show 7 ≤ 8 by decide) localPos (SuccessorRun.committed row boundary b) effective
  exact ⟨same.symm, owner.symm, record.symm⟩

end
end RTDB.System.Multi.SuccessorTenure
