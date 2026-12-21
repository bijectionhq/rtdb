import RTDB.System.Compose.ClaimRefinement
import RTDB.System.Multi.SuccessorRun

set_option autoImplicit false

namespace RTDB.System.Multi.SuccessorRun

open Compose
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure export_ideal_faithful)

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- At the restored follower's cut, identify both the exact six-slot history
and the ticket carried out of the observed takeover. The register is scoped
to this database. Associating its prepared capability with the initiating
call remains external. Delivery to the journal is a subsequent turn. -/
theorem replacement_claim {V : Type} {backend : Backend V} {s : State backend}
    (row : Nat → Database.Slot V) (db : DatabaseId)
    {apps : DatabaseId → Database.Replica} (routed : Nat → Nat → Option Request)
    (prior : (backend.journal s.log db).view.history = (HistoryA.birthPage row).records)
    (live : s.nodes 0 = .running 2 apps) (follower : (apps db).writer = ⟨.follower, 1, 6⟩)
    (allocator : s.nextProposal = 1)
    (binding : routed 2 2 = (emitted s (.replica db 0 (.claim .none none))).head?) :
    (List.range 6).map (fun i => history (takeover row) (i + 1)) =
      (backend.journal s.log db).view.history ∧
    Next s (.replica db 0 (.claim .none none)) (s.applyCommand db ⟨0, 2⟩ apps (.claim .none none)) ∧
    emitted s (.replica db 0 (.claim .none none)) = [⟨db, ⟨0, 2⟩, .claim 2 .none 1⟩] ∧
    (∃ wf : WriterFaithfulTenure (takeover row),
      (export_ideal_faithful HistoryA.inj ((install_steps row).reachable (PriorWriter.reached row))
        wf id).claimed ⟨2, 2, 6⟩) ∧
    ∃ (sent : _root_.Logkeeper.HeadAnnex.Record Nat)
      (core : _root_.Logkeeper.WriterLifecycle.Core (Nat × Nat)),
      _root_.Logkeeper.HotPublication.lease sent.version core sent = some ((2, 2), 2) ∧
      SuccessorClaim.replyAt (takeover row) routed
        (_root_.Logkeeper.HotPublication.lease sent.version core sent) =
          some (db, ⟨0, 2⟩, .none, .claimed 2 6 1) := by
  have ticket : s.nextProposal ≤ maxProposal := by rw [allocator]; decide
  obtain ⟨step, issued, _⟩ := SuccessorClaim.issue (s := s) (db := db) (id := ⟨0, 2⟩) (v := 1) (a := 6)
    .none live follower (by decide) ticket
  change emitted s (.replica db 0 (.claim .none none)) =
    [⟨db, ⟨0, 2⟩, .claim 2 .none s.nextProposal⟩] at issued
  rw [allocator] at issued
  obtain ⟨wf, _, opener, owner⟩ := tenure row
  obtain ⟨exported, _, sent, core, _, _, _, _, leased, reply⟩ :=
    SuccessorClaim.refine_issued (opened row) HistoryA.inj
      ((install_steps row).reachable (PriorWriter.reached row)) wf opener issued binding
  obtain ⟨g, gen, own, _⟩ := (opened row).genesis
  obtain ⟨time, installed⟩ := (opened row).installed
  have key : wf.writerKey 2 = 2 :=
    ((wf.ownerMatchesGenesis 2 time g installed gen).trans (congrArg wf.writerKey own)).symm.trans owner
  rw [key] at exported
  refine ⟨?_, step, issued, ⟨wf, exported⟩, sent, core, leased, reply⟩
  exact Eq.trans (by rfl) prior.symm

end RTDB.System.Multi.SuccessorRun
