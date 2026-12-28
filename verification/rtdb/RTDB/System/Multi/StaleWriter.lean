import RTDB.Log.Contract
import Logkeeper.Ideal.PriorWriter
import Logkeeper.Ideal.SealedRead
import Logkeeper.WriterPipeline
import RTDB.System.Multi.SuccessorRun
import RTDB.Writer.Tenure

set_option autoImplicit false

namespace RTDB.System.Multi.StaleWriter

open _root_.Logkeeper.Ideal _root_.Logkeeper.WriterPipeline _root_.Logkeeper.WriterLifecycle
open SuccessorRun

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type} (row : Nat → R) (boundary b c : R)

/-- An unchanged local epoch and one pending head read. The old positive
answer is for a read begun after staging C, before the CAS. A reread
observing the winner cannot dispatch C. Neither case predicts delivery. -/
theorem local_resume (late : List Reply) :
    let keys : Nat × Nat := (1, 1)
    let widths := [1, 2, 3]
    let pending := beginRound ⟨widths, [], [1]⟩
    Writer.Tenure.tenancyAdmit (.open 1) 1 .batch = some (.open 1) ∧
    stage ⟨widths, [], []⟩ (.live keys) false 0 1 1 = some ⟨widths, [], [1]⟩ ∧
    (dispatch (.live keys) true pending).sent = widths ++ [1] ∧
    Lane (dispatch (.live keys) true pending).sent widths [1] ∧
    (dispatch (.live keys) false pending).sent = widths ∧
    (dispatch (late.foldl onReply (.broken .fenced keys)) true pending).sent = widths := by
  intro keys widths pending
  have one : Lane [1] [1] [] := Lane.finish (done := []) (width := 1) (queue := []) (.post .init 1)
  have two : Lane [1, 2] [1, 2] [] := Lane.finish (done := [1]) (width := 2) (queue := []) (.post one 2)
  have three : Lane widths widths [] := Lane.finish (done := [1, 2]) (width := 3) (queue := []) (.post two 3)
  exact ⟨rfl, Stale.resume keys widths widths [] three late⟩

/-- No open quorum remains. Even answers delayed from different earlier
cuts cannot supply an append quorum for the old segment above six. -/
theorem denial_from_open {u : Sys Nat Nat R Nat}
    (run : Steps HistoryA.hash [] (takeover row) u) :
    ¬ Writer.Tenure.FreshQuorum u 1 ∧ ∀ p, 6 < p →
      ¬ Committed u 1 p ∧ ¬ Acked u 1 p ∧ ¬ Stale.Delayed HistoryA.hash [] u 1 p := by
  have reach := (install_steps row).reachable (PriorWriter.reached row)
  have winner := opened row
  have exclusive := HistoryA.retained_exclusivity row (takeover_steps row)
    winner.hot (cuts row).2.2.2.1 run
  obtain ⟨sr, g, _, gen, below, deny⟩ := Stale.after_takeover HistoryA.inj reach
    (S := 1) (i := 4) rfl (cuts row).2.1 (by decide)
  obtain ⟨header, actual, _, base⟩ := winner.genesis
  rw [gen] at actual
  cases actual
  exact ⟨exclusive.2, fun p hp => deny u run p (by omega)⟩

/-- Neither the boundary nor B is needed to rule out old votes. -/
theorem denial {u : Sys Nat Nat R Nat}
    (run : Steps HistoryA.hash [] (throughB row boundary b) u) :
    ¬ Writer.Tenure.FreshQuorum u 1 ∧ ∀ p, 6 < p →
      ¬ Committed u 1 p ∧ ¬ Acked u 1 p ∧ ¬ Stale.Delayed HistoryA.hash [] u 1 p := by
  exact denial_from_open row
    ((boundary_steps row boundary).trans ((append_steps row boundary b).trans run))

/-- Dropping the segment from the evidence would count a genuine quorum
at seven for the wrong writer. Nor can the authoritative rejection choose
the transport result: clean refusals and a retry classify differently. -/
theorem wrong_segment :
    let t := throughB row boundary b
    Committed t 2 7 ∧ ¬ Committed t 1 7 ∧
    classify (fun _ => ⟨false, true⟩) HistoryA.genesis.members = .definite ∧
    classify (fun k => ⟨decide (k = 1), true⟩) HistoryA.genesis.members = .unknown := by
  intro t
  exact ⟨committed_prefix (show 7 ≤ 8 by decide) (committed row boundary b),
    ((denial row boundary b .refl).2 7 (by decide)).1, rfl, rfl⟩

/-- The two original votes precede the report at 29. They remain valid
after B. Ideal permits recording the same end again at the later cursor.
This does not create another append or imply a client received a reply. -/
theorem earlier_completion :
    let t := throughB row boundary b
    Stale.Delayed HistoryA.hash [] t 1 6 ∧
      ∃ u, Step HistoryA.hash [] t u ∧ AckedAt u 1 6 t.now := by
  intro t
  let line := HistoryA.continuedLine row b
  have past := ((HistoryA.continuedLine row b).interval (show 29 ≤ 30 by decide)).steps
  rw [HistoryA.continued_six] at past
  have path := past.trans ((takeover_steps row).trans
    ((boundary_steps row boundary).trans (append_steps row boundary b)))
  have prior := (line.prefixAt 29).rooted.syncTrace.reachable
  have majority : Quorum HistoryA.genesis.members HistoryA.votes := by unfold Quorum; decide
  have admitted : ∀ k ∈ HistoryA.genesis.members, HistoryA.votes k = true →
      6 ≤ (HistoryA.continued row b 29).aacc k 1 := by
    intro k _ voted
    simp [HistoryA.votes] at voted
    rcases voted with rfl | rfl <;> exact Nat.le_refl 6
  exact ⟨⟨HistoryA.genesis, HistoryA.votes, majority,
    fun k hk vote => ⟨_, prior, path, rfl, admitted k hk vote⟩⟩,
    Stale.late_commit HistoryA.inj prior path (g := HistoryA.genesis) (i := 4) rfl rfl
      ⟨HistoryA.genesis, rfl, HistoryA.votes, majority, admitted⟩ (by decide) (Nat.le_refl 6)⟩

/-- Move the fence between the second acceptance and the first report of
seven. In this alternative the fence cannot certify six, even though the
writer cursor still says six. The late report advances only that cursor. -/
theorem in_flight :
    let a := HistoryA.continued row c 33
    Committed a 1 7 ∧ ∃ t u, Steps HistoryA.hash [] a t ∧
      t.wcommit 1 = 6 ∧ Cert t 1 HistoryA.votes 7 ∧
      (∀ F, ¬ Cert t 1 F 6) ∧ Step HistoryA.hash [] t u ∧
      AckedAt u 1 7 t.now := by
  intro a
  have reached := ((HistoryA.continuedLine row c).prefixAt 33).rooted.syncTrace.reachable
  have majority : Quorum HistoryA.genesis.members HistoryA.votes := by unfold Quorum; decide
  have held : Committed a 1 7 := by
    refine ⟨HistoryA.genesis, rfl, HistoryA.votes, majority, ?_⟩
    intro k _ voted
    unfold HistoryA.votes at voted
    rcases of_decide_eq_true voted with rfl | rfl <;> exact Nat.le_refl 7
  have first := Step.fence (H := HistoryA.hash) (d0 := []) a 1 1 HistoryA.genesis
    rfl (by decide) ⟨rfl, rfl⟩
  have both := (Steps.tail .refl first).tail
    (.fence _ 2 1 HistoryA.genesis rfl (by decide) ⟨rfl, rfl⟩)
  obtain ⟨u, record, ack⟩ := Stale.late_commit HistoryA.inj reached both
    (g := HistoryA.genesis) (i := 4) rfl rfl held (by decide) (Nat.le_succ 6)
  refine ⟨held, _, u, both, rfl, ?_, ?_, record, ack⟩
  · refine ⟨HistoryA.genesis, rfl, majority, ?_, 1, by decide, by decide, Nat.le_refl 7⟩
    intro k _ voted
    unfold HistoryA.votes at voted
    rcases of_decide_eq_true voted with rfl | rfl <;> exact ⟨rfl, Nat.le_refl 7⟩
  · intro F short
    have impossible := _root_.Logkeeper.Ideal.PriorWriter.ceiling short
      (Steps.refl (H := HistoryA.hash) (d0 := [])) (both.keeps_commit HistoryA.inj reached held)
    exact (by decide : ¬ (7 ≤ 6)) impossible

/-- Same retained prefix and local queue. With no takeover the seventh
old record gets a writer fact. After B even an actual old-key local write
of C leaves the boundary and B on segment two, and cannot commit on one.
Position seven here is the old writer's next position, independent of B. -/
theorem counterbranch :
    let t := throughB row boundary b
    Steps HistoryA.hash [] (HistoryA.untrimmed row 15) (HistoryA.continued row c 34) ∧
    (HistoryA.continued row c 34).log 1 7 = c ∧
    AckedAt (HistoryA.continued row c 34) 1 7 33 ∧
    Steps HistoryA.hash [] (HistoryA.untrimmed row 15) t ∧
    (∀ late : List Reply, (dispatch (.live ((1, 1) : Nat × Nat)) true
        (beginRound ⟨[1, 2, 3], [], [1]⟩)).sent = [1, 2, 3, 1] ∧
      (dispatch (late.foldl onReply (.broken .fenced ((1, 1) : Nat × Nat))) true
        (beginRound ⟨[1, 2, 3], [], [1]⟩)).sent = [1, 2, 3]) ∧
    ∃ posted, Step HistoryA.hash [] t posted ∧ posted.log 1 7 = c ∧
      posted.log 2 7 = boundary ∧ posted.log 2 8 = b ∧ Committed posted 2 8 ∧
      ∀ u, Steps HistoryA.hash [] posted u →
        ¬ Committed u 1 7 ∧ ¬ Acked u 1 7 ∧ ¬ Stale.Delayed HistoryA.hash [] u 1 7 := by
  intro t
  have live := ((HistoryA.continuedLine row c).interval (show 30 ≤ 34 by decide)).steps
  rw [HistoryA.continued_six] at live
  have post := Step.write (H := HistoryA.hash) (d0 := []) t 1 c HistoryA.genesis 4
    rfl rfl (Nat.le_refl 7)
  refine ⟨live, rfl, ⟨HistoryA.seventhFact, List.mem_cons_self, rfl, rfl, rfl, rfl⟩,
    (takeover_steps row).trans ((boundary_steps row boundary).trans (append_steps row boundary b)),
    ?_, _, post, rfl, rfl, rfl, post.keeps_commit
      (reachable_inv HistoryA.inj (reachable row boundary b)) (committed row boundary b), ?_⟩
  · intro late
    obtain ⟨_, _, sent, _, _, stopped⟩ := local_resume late
    exact ⟨sent, stopped⟩
  · intro u rest
    exact (denial row boundary b ((Steps.tail .refl post).trans rest)).2 7 (by decide)

end

end RTDB.System.Multi.StaleWriter
