import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Compose.Allocation

variable {V : Type} {backend : Backend V} {s : State backend}
  {db : DatabaseId} {id : SessionId} {apps : DatabaseId → Database.Replica}
  {v a : Nat}

/-- The last proposal may be issued. The counter then denotes exhaustion.
The epoch bound is strict because the request names the successor epoch. -/
theorem issue_iff (guard : Writer.Guard)
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, v, a⟩) :
    let cmd := Database.Command.claim guard none
    let issued := s.applyCommand db id apps cmd
    (Next s (.replica db id.node cmd) issued ∧
      emitted s (.replica db id.node cmd) = [⟨db, id, .claim (v + 1) guard s.nextProposal⟩] ∧
      issued.nextProposal = s.nextProposal + 1) ↔
      v < 2 ^ 64 - 1 ∧ s.nextProposal ≤ maxProposal := by
  intro cmd issued
  constructor
  · rintro ⟨edge, calls, _⟩
    have ticket := edge.emitted_claim_ticket (db := db) (issuer := id) (epoch := v + 1)
      (guard := guard) (proposal := s.nextProposal) (by rw [calls]; exact List.mem_cons_self)
    refine ⟨?_, ticket.2.2⟩
    apply Classical.byContradiction
    intro full
    simp [cmd, emitted, live, Database.Command.step, Database.Command.event, follower,
      Writer.Session.step, Writer.Session.nextEpoch, full, Database.Command.logRequest] at calls
  · rintro ⟨epoch, room⟩
    obtain ⟨edge, calls, _, consumed, _⟩ := SuccessorClaim.issue (id := id) (db := db) guard live follower epoch room
    exact ⟨edge, calls, consumed⟩

/-- Count from the actual allocator, including its final legal ticket. -/
def proposals (s : State backend) := maxProposal + 1 - s.nextProposal

theorem proposalRoom (n : Nat) :
    n + 1 ≤ proposals s ↔ s.nextProposal + n ≤ maxProposal := by
  unfold proposals
  omega

theorem proposalSpent {t : State backend} (room : s.nextProposal ≤ maxProposal)
    (advance : t.nextProposal = s.nextProposal + 1) :
    proposals t + 1 = proposals s := by
  unfold proposals
  omega

/-- Even if the node is recycled and the old reply is observed, no pending
claim from the predecessor can satisfy the new ballot. -/
theorem pendingExcluded (run : Run (machine backend)) {i : Nat}
    (guard : Writer.Guard)
    (live : (run.state i).nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, v, a⟩)
    (epoch : v < 2 ^ 64 - 1) (room : (run.state i).nextProposal ≤ maxProposal) :
    let s := run.state i
    let cmd := Database.Command.claim guard none
    let t := s.applyCommand db id apps cmd
    Next s (.replica db id.node cmd) t ∧ proposals t + 1 = proposals s ∧
      ∀ oldDb oldId e g p, Request.mk oldDb oldId (.claim e g p) ∈ s.pending →
        p < s.nextProposal ∧ ∀ version cover,
          ¬ ∃ u, Next t (.replica db id.node (.reply (.claimed version cover p))) u := by
  intro s cmd t
  obtain ⟨edge, _, _, advance, ballot, _⟩ := SuccessorClaim.issue (id := id) (db := db) guard live follower epoch room
  refine ⟨edge, proposalSpent room advance, ?_⟩
  intro oldDb oldId e g p queued
  have lower := SuccessorClaim.pending_lower run (j := i) queued
  refine ⟨lower, ?_⟩
  intro version cover
  have running : t.nodes id.node = .running id.boot
      (update apps db (cmd.step (apps db) s.nextProposal).1) := update_at _ _ _
  exact SuccessorClaim.delayed (db := db) (id := id) (epoch := v + 1)
    running (by rw [update_at]; exact ballot) lower

end RTDB.System.Compose.Allocation
