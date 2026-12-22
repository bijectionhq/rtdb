import RTDB.Link.Generated
import RTDB.Writer.Schedule
import RTDB.System.Multi.SeatRecovery
import RTDB.System.Multi.SuccessionTokens
import RTDB.Writer.Session

set_option linter.unusedSimpArgs false

/-! Writer succession guards. `recovery/cursor.rs` `admits` decides the `Kept` token that `recover_prefix` replays
through (Lean `Schedule.recoveryAdmits`, which `Schedule.recovery_bounds` characterizes), and `serves` decides the
`Serving` token the successor installs its acknowledged end from (`SeatRecovery.Recovery.prefixAdmits`). Together they
are exactly `SeatRecovery.Recovery.admits`, whose `restart` gives the successor's state and resume cursor. The
recovered writer's folded state at the kept head is the uninterrupted writer's record by `Schedule.replayed`. -/

namespace RTDB.Link.writer_recovery

open RTDB.System.Multi

theorem link_admits (acknowledged : Nat) (installed : Option Nat) (head : Nat) :
    admits acknowledged installed head ↔ Schedule.recoveryAdmits acknowledged installed head = true := by
  rw [Schedule.recovery_bounds]
  cases installed <;> simp [admits]

theorem link_serves (writer_epoch prefix_epoch acknowledged floor : Nat) (installed : Option Nat) (head : Nat) :
    serves writer_epoch prefix_epoch acknowledged floor ↔
      SeatRecovery.Recovery.prefixAdmits
        ⟨acknowledged, installed, head, writer_epoch, prefix_epoch, floor⟩ = true := by
  simp [serves, SeatRecovery.Recovery.prefixAdmits]
  omega

/-- Both production guards pass exactly when the Lean recovery admits: the successor serves only on a recovery that
`SeatRecovery.restart` describes. -/
theorem recovery_admits (r : SeatRecovery.Recovery) :
    (admits r.acknowledged r.installed r.head ∧ serves r.writerEpoch r.prefixEpoch r.acknowledged r.floor) ↔
      r.admits = true := by
  unfold SeatRecovery.Recovery.admits SeatRecovery.Recovery.headAdmits
  rw [Bool.and_eq_true, ← link_admits, ← link_serves (installed := r.installed) (head := r.head)]

/-- The Lean `Kept` token forms exactly when the production guard `admits` passes. -/
theorem kept_token (acknowledged : Nat) (installed : Option Nat) (head : Nat) :
    (∃ k, SuccessionTokens.kept acknowledged installed head = .ok k) ↔ admits acknowledged installed head :=
  SuccessionTokens.kept_forms.trans
    ((Schedule.recovery_bounds acknowledged installed head).symm.trans
      (link_admits acknowledged installed head).symm)

/-- The Lean `Serving` token forms from a kept head exactly when the replay ended there and `serves` passes. -/
theorem serving_token (k : SuccessionTokens.Kept) (writer_epoch prefix_epoch prefix_head floor : Nat) :
    (∃ s, k.serving writer_epoch prefix_epoch prefix_head floor = some s) ↔
      prefix_head = k.head ∧ serves writer_epoch prefix_epoch k.acknowledged floor :=
  SuccessionTokens.serving_forms.trans (and_congr Iff.rfl
    ((SeatRecovery.prefix_iff ⟨k.acknowledged, none, k.head, writer_epoch, prefix_epoch, floor⟩).symm.trans
      (link_serves writer_epoch prefix_epoch k.acknowledged floor none k.head).symm))

theorem link_holds (epoch tenure fenced head : Nat) :
    holds epoch tenure fenced head ↔ Writer.Session.claimHolds epoch tenure fenced head = true := by
  simp [holds, Writer.Session.claimHolds]

/-- The writer session's `claimed` step, decided by production. A writer claiming at `epoch` with no handoff expectation
and no newer epoch seen, whose claim requested the floor `fenced`, meets a round answered under `tenure` at head
`cover`. The session installs (`ledgerInstall`) exactly when production's `holds` (`cursor::claimed`) and `admits`
(`cursor::kept`, over the session's applied cursor as the protected end) both pass; otherwise it displaces, regresses
or ignores the answer. This is B1 link gap 1's writer arm for the claim. -/
theorem claimed_installs (s : Writer.Session.State) (epoch tenure fenced cover : Nat)
    (claiming : s.phase = .claiming epoch none fenced) (fresh : s.seen ≤ epoch) :
    (Writer.Session.step s (.claimed tenure cover)).2 = [.ledgerInstall tenure] ↔
      (holds epoch tenure fenced cover ∧ admits s.applied none cover) := by
  rw [link_holds, link_admits]
  rcases s with ⟨phase, seen, applied⟩
  simp only at claiming fresh
  subst claiming
  by_cases same : epoch = tenure
  · subst same
    have current : ¬ epoch < seen := by omega
    by_cases below : cover < fenced
    · have short : ¬ fenced ≤ cover := by omega
      simp [Writer.Session.step, Writer.Session.claimAdmission, Writer.Session.handoffOk, Writer.Session.claimHolds,
        Schedule.recoveryAdmits, current, below, short]
    · by_cases lost : cover < applied
      · have short : ¬ applied ≤ cover := by omega
        simp [Writer.Session.step, Writer.Session.claimAdmission, Writer.Session.handoffOk, Writer.Session.claimHolds,
          Schedule.recoveryAdmits, current, below, lost, short]
      · have reached : fenced ≤ cover := by omega
        have kept : applied ≤ cover := by omega
        simp [Writer.Session.step, Writer.Session.claimAdmission, Writer.Session.handoffOk, Writer.Session.claimHolds,
          Schedule.recoveryAdmits, current, below, lost, reached, kept]
  · have other : tenure ≠ epoch := fun h => same h.symm
    simp [Writer.Session.step, Writer.Session.claimHolds, same, other]

#print axioms link_holds
#print axioms claimed_installs
#print axioms link_admits
#print axioms link_serves
#print axioms recovery_admits
#print axioms kept_token
#print axioms serving_token

end RTDB.Link.writer_recovery
