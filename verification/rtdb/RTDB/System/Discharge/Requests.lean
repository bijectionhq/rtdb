import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Discharge

open RTDB.System.Compose

variable {Value : Type} {backend : Backend Value}

abbrev Emits (before : State backend) (action : Action backend) (request : Request) : Prop :=
  request ∈ emitted before action

theorem command_emits_claim {command : Database.Command} {replica : Database.Replica}
    {candidate epoch proposal : Nat} {guard : RTDB.Writer.Guard}
    (claim : Request.Kind.claim epoch guard proposal ∈ (command.step replica candidate).2) :
    ∃ event, command.event = some event ∧
      RTDB.Writer.Session.Effect.claim epoch guard ∈ (RTDB.Writer.Session.step replica.writer event).2 ∧
      proposal = candidate := by
  unfold Database.Command.step at claim
  split at claim
  · simp at claim
  · rename_i event eventEq
    obtain ⟨effect, emitted, mapped⟩ := List.mem_filterMap.mp claim
    cases effect with
    | claim actualEpoch actualGuard =>
      simp only [Database.Command.logRequest, Option.some.injEq, Request.Kind.claim.injEq] at mapped
      obtain ⟨rfl, rfl, rfl⟩ := mapped
      exact ⟨event, eventEq, emitted, rfl⟩
    | append =>
      cases command <;> simp [Database.Command.logRequest, Option.bind_eq_some_iff] at mapped
    | _ => simp [Database.Command.logRequest] at mapped

open RTDB.Writer.Session in
private theorem claim_effects {state : State} {event : Event}
    {epoch : Nat} {guard : RTDB.Writer.Guard}
    (emitted : .claim epoch guard ∈ (step state event).2) :
    (step state event).2 = [.claim epoch guard] := by
  cases phase : state.phase <;> cases event <;> simp [step, phase, ready_eq, recovered] at emitted ⊢
  all_goals repeat' first
    | solve | simp_all
    | split at emitted

private theorem command_claim_singleton {command : Database.Command} {replica : Database.Replica}
    {candidate epoch proposal : Nat} {guard : RTDB.Writer.Guard}
    (claim : Request.Kind.claim epoch guard proposal ∈ (command.step replica candidate).2) :
    (command.step replica candidate).2 = [.claim epoch guard proposal] := by
  obtain ⟨_, event, emitted, chosen⟩ := command_emits_claim claim
  simp [Database.Command.step, event, claim_effects emitted, Database.Command.logRequest, chosen]

private theorem emitted_claims_equal {before : State backend} {action : Action backend}
    {firstDb lastDb : DatabaseId} {firstIssuer lastIssuer : SessionId}
    {firstEpoch lastEpoch firstProposal lastProposal : Nat}
    {firstGuard lastGuard : RTDB.Writer.Guard}
    (first : Emits before action ⟨firstDb, firstIssuer, .claim firstEpoch firstGuard firstProposal⟩)
    (last : Emits before action ⟨lastDb, lastIssuer, .claim lastEpoch lastGuard lastProposal⟩) :
    (⟨firstDb, firstIssuer, .claim firstEpoch firstGuard firstProposal⟩ : Request) =
      ⟨lastDb, lastIssuer, .claim lastEpoch lastGuard lastProposal⟩ := by
  cases action with
  | replica db node command =>
    cases running : before.nodes node with
    | stopped => simp [Emits, emitted, running] at first
    | running boot replicas =>
      simp only [Emits, emitted, running, List.mem_map] at first
      obtain ⟨_, firstClaim, equality⟩ := first
      cases equality
      simpa [Emits, emitted, running, command_claim_singleton firstClaim, eq_comm] using last
  | _ => simp [Emits, emitted] at first

theorem claim_proposal_unique (run : Run (machine backend)) {earlier later proposal : Nat}
    {firstDb lastDb : DatabaseId} {firstIssuer lastIssuer : SessionId}
    {firstEpoch lastEpoch : Nat} {firstGuard lastGuard : RTDB.Writer.Guard}
    (first : Emits (run.state earlier) (run.action earlier)
      ⟨firstDb, firstIssuer, .claim firstEpoch firstGuard proposal⟩)
    (last : Emits (run.state later) (run.action later)
      ⟨lastDb, lastIssuer, .claim lastEpoch lastGuard proposal⟩) :
    earlier = later ∧
      (⟨firstDb, firstIssuer, .claim firstEpoch firstGuard proposal⟩ : Request) =
        ⟨lastDb, lastIssuer, .claim lastEpoch lastGuard proposal⟩ := by
  rcases Nat.lt_trichotomy earlier later with forward | rfl | backward
  · exact (Nat.lt_irrefl _ (claim_tickets_are_fresh run forward first last)).elim
  · exact ⟨rfl, emitted_claims_equal first last⟩
  · exact (Nat.lt_irrefl _ (claim_tickets_are_fresh run backward last first)).elim

def RequiredAt (run : Run (machine backend)) (time : Nat) (request : Request) : Prop :=
  ∃ action, run.action time = .log action ∧
    request ∈ backend.requires (run.state time).log action (run.state (time + 1)).log

theorem RequiredAt.origin {run : Run (machine backend)} {time : Nat} {request : Request}
    (required : RequiredAt run time request) :
    ∃ earlier < time, Emits (run.state earlier) (run.action earlier) request := by
  obtain ⟨_, logged, member⟩ := required
  exact required_previously_emitted run logged member

private theorem consume_sublist {pending needed remaining : List Request}
    (consumed : Request.consume pending needed = some remaining) :
    List.Sublist remaining pending := by
  induction needed generalizing pending with
  | nil =>
    simp [Request.consume] at consumed
    subst remaining
    exact List.Sublist.refl _
  | cons first more ih =>
    by_cases present : first ∈ pending
    · have tail : Request.consume (pending.erase first) more = some remaining := by
        simpa [Request.consume, present] using consumed
      exact (ih tail).trans List.erase_sublist
    · simp [Request.consume, present] at consumed

private theorem consumed_count {pending needed remaining : List Request} {request : Request}
    (consumed : Request.consume pending needed = some remaining)
    (required : request ∈ needed) :
    remaining.count request ≤ pending.count request - 1 := by
  induction needed generalizing pending with
  | nil => simp at required
  | cons first more ih =>
    by_cases present : first ∈ pending
    · have consumedTail : Request.consume (pending.erase first) more = some remaining := by
        simpa only [Request.consume, ite_eq_left present] using consumed
      rcases List.mem_cons.mp required with rfl | inTail
      · simpa only [List.count_erase_self] using
          (consume_sublist consumedTail).count_le request
      · exact Nat.le_trans (ih consumedTail inTail)
          (Nat.sub_le_sub_right (List.erase_sublist.count_le request) 1)
    · simp [Request.consume, present] at consumed

private theorem claim_below_allocator (run : Run (machine backend)) {time epoch proposal : Nat}
    {db : DatabaseId} {issuer : SessionId} {guard : RTDB.Writer.Guard}
    (pending : (⟨db, issuer, .claim epoch guard proposal⟩ : Request) ∈ (run.state time).pending) :
    proposal < (run.state time).nextProposal := by
  obtain ⟨earlier, prior, issued⟩ := pending_previously_emitted run pending
  have allocated := (run.next earlier).emitted_claim_ticket issued
  exact Nat.lt_of_lt_of_le allocated.2.1 (proposal_monotone run prior)

private theorem no_emission_count {before after : State backend} {action : Action backend}
    (step : Next before action after) {request : Request}
    (noEmission : ¬ Emits before action request) :
    after.pending.count request ≤ before.pending.count request := by
  cases step with
  | log _ consumed => exact (consume_sublist consumed).count_le _
  | @replica db node boot replicas command running _ _ =>
    have empty : ((command.step (replicas db) before.nextProposal).2.map
        (Request.mk db ⟨node, boot⟩)).count request = 0 := by
      apply List.count_eq_zero_of_not_mem
      intro member
      exact noEmission (by simpa only [Emits, emitted, running] using member)
    simp [State.applyCommand, empty]
  | _ => exact Nat.le_refl _

private theorem count_after_replica {before after : State backend} {action : Action backend}
    (step : Next before action after) {db : DatabaseId} {issuer : SessionId}
    {epoch proposal : Nat} {guard : RTDB.Writer.Guard}
    (emitted : Emits before action ⟨db, issuer, .claim epoch guard proposal⟩)
    (noneBefore : (⟨db, issuer, .claim epoch guard proposal⟩ : Request) ∉ before.pending) :
    after.pending.count ⟨db, issuer, .claim epoch guard proposal⟩ = 1 := by
  cases step with
  | replica running _ _ =>
    simp only [Emits, Compose.emitted, running, List.mem_map] at emitted
    obtain ⟨_, issued, equality⟩ := emitted
    cases equality
    simp [State.applyCommand, command_claim_singleton issued, List.count_eq_zero_of_not_mem noneBefore]
  | _ => simp [Emits, Compose.emitted] at emitted

private theorem pending_claim_count (run : Run (machine backend)) (time : Nat)
    (db : DatabaseId) (issuer : SessionId) (epoch : Nat) (guard : RTDB.Writer.Guard) (proposal : Nat) :
    (run.state time).pending.count ⟨db, issuer, .claim epoch guard proposal⟩ ≤ 1 := by
  let request : Request := ⟨db, issuer, .claim epoch guard proposal⟩
  classical
  change (run.state time).pending.count request ≤ 1
  induction time with
  | zero => simp [run.initial.2.1]
  | succ time ih =>
    by_cases emitted : Emits (run.state time) (run.action time) request
    · have allocated := ((run.next time).emitted_claim_ticket emitted).1
      have noneBefore : request ∉ (run.state time).pending := by
        intro pending
        have lower := claim_below_allocator run pending
        rw [allocated] at lower
        exact (Nat.lt_irrefl _) lower
      exact Nat.le_of_eq (count_after_replica (run.next time) emitted noneBefore)
    · exact Nat.le_trans (no_emission_count (run.next time) emitted) ih

private theorem required_count {before after : State backend} {action : backend.Action}
    (step : Next before (.log action) after) {request : Request}
    (required : request ∈ backend.requires before.log action after.log) :
    after.pending.count request ≤ before.pending.count request - 1 := by
  cases step with
  | log _ consumed => exact consumed_count consumed required

private theorem required_claim_once_in_order (run : Run (machine backend)) {earlier later : Nat}
    {db : DatabaseId} {issuer : SessionId} {epoch proposal : Nat} {guard : RTDB.Writer.Guard}
    (ordered : earlier < later)
    (first : RequiredAt run earlier ⟨db, issuer, .claim epoch guard proposal⟩)
    (last : RequiredAt run later ⟨db, issuer, .claim epoch guard proposal⟩) : False := by
  let request : Request := ⟨db, issuer, .claim epoch guard proposal⟩
  obtain ⟨_, firstLabel, firstRequired⟩ := first
  have firstStep := firstLabel ▸ run.next earlier
  have firstBelow := claim_below_allocator run (firstStep.required_pending firstRequired)
  have dropped := required_count firstStep firstRequired
  have bounded := pending_claim_count run earlier db issuer epoch guard proposal
  have staysGone : (run.state later).pending.count request = 0 := by
    clear last
    induction ordered with
    | refl =>
      have empty : (run.state (earlier + 1)).pending.count
          ⟨db, issuer, .claim epoch guard proposal⟩ = 0 := by omega
      exact empty
    | @step time earlierTime ih =>
      have watermark := proposal_monotone run (Nat.le_trans (Nat.le_succ _) earlierTime)
      have absent : ¬ Emits (run.state time) (run.action time) request := fun present =>
        Nat.ne_of_lt (Nat.lt_of_lt_of_le firstBelow watermark)
          ((run.next time).emitted_claim_ticket present).1
      exact Nat.eq_zero_of_le_zero (ih ▸ no_emission_count (run.next time) absent)
  obtain ⟨_, lastLabel, lastRequired⟩ := last
  exact List.count_eq_zero.mp staysGone
    ((Next.required_pending (lastLabel ▸ run.next later)) lastRequired)

theorem required_claim_once (run : Run (machine backend)) {earlier later : Nat}
    {db : DatabaseId} {issuer : SessionId} {epoch proposal : Nat} {guard : RTDB.Writer.Guard}
    (first : RequiredAt run earlier ⟨db, issuer, .claim epoch guard proposal⟩)
    (last : RequiredAt run later ⟨db, issuer, .claim epoch guard proposal⟩) : earlier = later := by
  rcases Nat.lt_trichotomy earlier later with forward | same | backward
  · exact (required_claim_once_in_order run forward first last).elim
  · exact same
  · exact (required_claim_once_in_order run backward last first).elim

/-- A routed claim carrying the append's proposal identifies the very turn
that supplied its ballot, even when other sessions have outstanding work.
The routing time itself need not precede the append by provenance alone. -/
theorem append_origin (run : Run (machine backend)) {sent routed : Nat}
    {db target : DatabaseId} {issuer claimant : SessionId} {epoch position proposal claimed : Nat}
    {guard : Writer.Guard} {digest : Core.Digest}
    (append : Emits (run.state sent) (run.action sent)
      ⟨db, issuer, .append epoch position proposal digest⟩)
    (required : RequiredAt run routed ⟨target, claimant, .claim claimed guard proposal⟩) :
    db = target ∧ issuer = claimant ∧ epoch = claimed ∧
      ∃ source < sent, source < routed ∧
        Emits (run.state source) (run.action source) ⟨db, issuer, .claim epoch guard proposal⟩ ∧
        ∀ other, RequiredAt run other ⟨target, claimant, .claim claimed guard proposal⟩ →
          other = routed := by
  obtain ⟨source, earlier, actualGuard, issued⟩ := append_follows_claim run append
  obtain ⟨origin, before, logged⟩ := required.origin
  obtain ⟨same, request⟩ := claim_proposal_unique run issued logged
  subst origin
  cases request
  exact ⟨rfl, rfl, rfl, source, earlier, before, issued, fun _ other => required_claim_once run other required⟩

theorem old_boot_cannot_supply (run : Run (machine backend)) {sent routed : Nat}
    {db : DatabaseId} {node : NodeId} {boot epoch position proposal claimed : Nat}
    {guard : Writer.Guard} {digest : Core.Digest}
    (append : Emits (run.state sent) (run.action sent)
      ⟨db, ⟨node, boot + 1⟩, .append epoch position proposal digest⟩) :
    ¬ RequiredAt run routed ⟨db, ⟨node, boot⟩, .claim claimed guard proposal⟩ := by
  intro required
  exact Nat.succ_ne_self boot (congrArg SessionId.boot (append_origin run append required).2.1)

end RTDB.System.Discharge
