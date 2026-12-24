import RTDB.System.Compose.ControlEmission

set_option autoImplicit false

namespace RTDB.System.Compose

variable {V : Type} {backend : Backend V}

/-- The installed writer at a caught-up cut.
This observation alone says nothing about another cut or the reader census. -/
structure AppliedHead (s : State backend) (db : DatabaseId) (id : SessionId)
    (epoch cut : Nat) : Prop where
  live : ∃ apps cover proposal, ControlEmission.Ready s db id apps epoch cover proposal
  head : (backend.journal s.log db).view.head = cut

namespace AppliedHead

variable {s t : State backend} {db : DatabaseId} {id : SessionId} {epoch cut : Nat}

theorem running (h : AppliedHead s db id epoch cut) :
    ∃ apps cover, s.nodes id.node = .running id.boot apps ∧
      (apps db).writer.phase = .writable epoch cover [] ∧ (apps db).writer.applied = cut := by
  obtain ⟨apps, cover, _, ready⟩ := h.live
  exact ⟨apps, cover, ready.running, ready.phase, ready.cursor.trans h.head⟩

theorem installed (h : AppliedHead s db id epoch cut) {l : Ledger}
    (stored : s.store.ledgers db = some l) :
    l.image.database = db ∧ l.image.epoch = some epoch := by
  obtain ⟨_, _, _, ready⟩ := h.live
  obtain ⟨other, found, active⟩ := ready.active
  have same := Option.some.inj (found.symm.trans stored)
  subst other
  exact ⟨s.store.ledgerKeys db l stored, active⟩

theorem otherBoot (h : AppliedHead s db id epoch cut) {boot : Nat}
    (different : boot ≠ id.boot) :
    ¬ AppliedHead s db ⟨id.node, boot⟩ epoch cut := by
  obtain ⟨_, _, live, _⟩ := h.running
  intro other
  obtain ⟨apps, _, clash, _⟩ := other.running
  change s.nodes id.node = .running boot apps at clash
  rw [live] at clash
  exact different (Node.running.inj clash).1.symm

/-- Extract the accepted interval from the actual deployment action.
The replica at the source, not a head reply, determines the lower endpoint. -/
theorem replay {apps : DatabaseId → Database.Replica} {cover : Nat} {flight : List Nat}
    (live : s.nodes id.node = .running id.boot apps)
    (phase : (apps db).writer.phase = .writable epoch cover flight)
    (step : Next s (.replica db id.node (.replay cut)) t) :
    let j := backend.journal s.log db
    j.view.floor ≤ (apps db).writer.applied ∧
    j.replayError (apps db).writer.applied cut = none ∧
    (apps db).writer.applied ≤ cut ∧ cut ≤ j.view.head ∧
    t.log = s.log ∧ ∃ after, t.nodes id.node = .running id.boot after ∧
      (after db).writer.applied = cut := by
  cases step with
  | replica running allowed _ =>
    rw [live] at running
    cases running
    obtain ⟨⟨floor, decoded⟩, lower, upper⟩ := allowed
    let after := update apps db ((Database.Command.replay cut).step (apps db) s.nextProposal).1
    refine ⟨floor, decoded, lower, upper, rfl, after, update_at _ _ _, ?_⟩
    simp [after, Database.Command.step, Database.Command.event, Writer.Session.step, phase,
      Nat.max_eq_right lower]

end AppliedHead
end RTDB.System.Compose
