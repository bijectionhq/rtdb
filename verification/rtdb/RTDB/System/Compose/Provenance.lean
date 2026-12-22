import RTDB.System.Compose.Deployment
import RTDB.Writer.Safety

set_option autoImplicit false

namespace RTDB.System.Compose

/-- The state and action alone determine whether this turn emits
a writer acknowledgment. A delivery to the client is separate. -/
def Acknowledges {V : Type} {b : Backend V} (s : State b) (a : Action b)
    (db : DatabaseId) (through : Nat) : Prop :=
  ∃ (node : NodeId) (command : Database.Command) (boot : Nat)
    (replicas : DatabaseId → Database.Replica),
    a = .replica db node command ∧ s.nodes node = .running boot replicas ∧
      Writer.Session.Effect.ack through ∈ command.effects (replicas db)

theorem Database.Command.ack_iff {command : Database.Command} {replica : Database.Replica} {through : Nat} :
    Writer.Session.Effect.ack through ∈ command.effects replica ↔
    ∃ epoch digest cover, command = .reply (.readBack epoch through digest true) ∧
      replica.writer.phase = .writable epoch cover ∧ 0 < through ∧ through ≤ replica.writer.applied := by
  constructor
  · intro ack
    unfold Database.Command.effects at ack
    cases event : command.event with
    | none => simp [event] at ack
    | some delivered =>
      simp only [event, Option.elim_some] at ack
      obtain ⟨epoch, cover, phase, rfl, applied⟩ :=
        Writer.Safety.ack_only_committed_applied_own replica.writer delivered through ack
      have positive : 0 < through := by
        simp [Writer.Session.step, phase, Writer.Session.ackIfApplied, Read.Ack.ack_gate] at ack
        grind
      cases command <;> simp [Database.Command.event] at event
      case reply observation =>
        cases observation <;> simp [Database.Observation.event] at event
        case readBack observedEpoch observedThrough digest own =>
          obtain ⟨rfl, rfl, rfl⟩ := event
          exact ⟨_, digest, cover, rfl, phase, positive, applied⟩
  · rintro ⟨epoch, digest, cover, rfl, phase, positive, applied⟩
    simp [Database.Command.effects, Database.Command.event, Database.Observation.event,
      Writer.Session.step, phase, Writer.Session.ackIfApplied, Read.Ack.ack_gate, positive, applied]

theorem Database.Command.ack_source {command : Database.Command} {replica : Database.Replica} {through : Nat}
    (ack : Writer.Session.Effect.ack through ∈ command.effects replica) :
    ∃ epoch digest, command = .reply (.readBack epoch through digest true) ∧
      through ≤ replica.writer.applied := by
  obtain ⟨e, d, _, event, _, _, applied⟩ := ack_iff.mp ack
  exact ⟨e, d, event, applied⟩

/-- Only the writable boot can acknowledge a positive, already applied
    position. Whether the journal permits this action is separate. -/
theorem Acknowledges.iff {V : Type} {b : Backend V} {s : State b} {a : Action b}
    {db : DatabaseId} {through : Nat} :
    Acknowledges s a db through ↔
    ∃ node boot rs epoch digest cover,
      a = .replica db node (.reply (.readBack epoch through digest true)) ∧
      s.nodes node = .running boot rs ∧ (rs db).writer.phase = .writable epoch cover ∧
      0 < through ∧ through ≤ (rs db).writer.applied := by
  constructor
  · rintro ⟨n, command, k, rs, rfl, live, ack⟩
    obtain ⟨e, d, c, rfl, phase, positive, applied⟩ := Database.Command.ack_iff.mp ack
    exact ⟨n, k, rs, e, d, c, rfl, live, phase, positive, applied⟩
  · rintro ⟨n, k, rs, e, d, c, rfl, live, phase, positive, applied⟩
    exact ⟨n, _, k, rs, rfl, live, Database.Command.ack_iff.mpr ⟨e, d, c, rfl, phase, positive, applied⟩⟩

/-- A single action determines its database and position even when the
    same action is legal more than once. -/
theorem Acknowledges.unique {V : Type} {b : Backend V} {s : State b} {a : Action b}
    {db db' : DatabaseId} {p q : Nat} (left : Acknowledges s a db p) (right : Acknowledges s a db' q) :
    db = db' ∧ p = q := by
  obtain ⟨_, _, _, _, _, _, rfl, _⟩ := Acknowledges.iff.mp left
  obtain ⟨_, _, _, _, _, _, equal, _⟩ := Acknowledges.iff.mp right
  cases equal
  exact ⟨rfl, rfl⟩

theorem Next.replica_permits {Value : Type} {backend : Backend Value}
    {before after : State backend}
    {db : DatabaseId} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica}
    {command : Database.Command} (step : Next before (.replica db node command) after)
    (running : before.nodes node = .running boot replicas) :
    command.allows (before.database db).journal (before.database db).ledger ⟨node, boot⟩ (replicas db) := by
  cases step with
  | replica runningHere allowed _ =>
    rw [running] at runningHere
    cases runningHere
    exact allowed

/-- Readback can emit an acknowledgement. It changes no replica field
    and sends no log request, even on a mismatch. -/
theorem Database.Command.readback_step (r : Database.Replica) (epoch p proposal : Nat)
    (digest : Core.Digest) (same : Bool) :
    (Database.Command.reply (.readBack epoch p digest same)).step r proposal = (r, []) := by
  cases phase : r.writer.phase <;>
    simp [Database.Command.step, Database.Command.event, Database.Observation.event,
      Writer.Session.step, phase, Database.Command.logRequest]
  split <;> simp [List.filterMap_cons, Database.Command.logRequest]

theorem Next.readback_iff {V : Type} {b : Backend V} {s t : State b}
    {db : DatabaseId} {node : NodeId} {boot epoch p : Nat} {digest : Core.Digest} {same : Bool}
    {rs : DatabaseId → Database.Replica} (live : s.nodes node = .running boot rs) :
    Next s (.replica db node (.reply (.readBack epoch p digest same))) t ↔
      t = s ∧ (epoch, digest) ∈ (rs db).writes ∧
        (b.journal s.log db).observed ⟨node, boot⟩ (.readBack epoch p digest same) := by
  have stay :
      s.applyCommand db ⟨node, boot⟩ rs (.reply (.readBack epoch p digest same)) = s := by
    simp [State.applyCommand, Database.Command.readback_step, ← live]
  constructor
  · intro step
    refine ⟨?_, step.replica_permits live⟩
    cases step with
    | replica running =>
      rw [live] at running
      cases running
      exact stay
  · rintro ⟨eq, written, observed⟩
    subst t
    have result : Next s (.replica db node (.reply (.readBack epoch p digest same)))
        (s.applyCommand db ⟨node, boot⟩ rs (.reply (.readBack epoch p digest same))) :=
      Next.replica live ⟨written, observed⟩ (by simp [Database.Command.readback_step])
    rwa [stay] at result

/-- A legal acknowledgment can be repeated immediately. A client
    delivery count cannot be reconstructed by inspecting these states. -/
theorem Acknowledges.unchanged {V : Type} {b : Backend V} {s t : State b} {a : Action b}
    {db : DatabaseId} {through : Nat} (ack : Acknowledges s a db through) (step : Next s a t) :
    t = s := by
  obtain ⟨_, _, _, _, _, _, rfl, live, _⟩ := Acknowledges.iff.mp ack
  exact ((Next.readback_iff live).mp step).1

/-- A classifier that sees only the before and after deployment states
    cannot distinguish this emitted effect from an idle turn. -/
theorem Acknowledges.state_insufficient {V : Type} {b : Backend V} {s t : State b} {a : Action b}
    {db : DatabaseId} {through : Nat} (ack : Acknowledges s a db through) (step : Next s a t) :
    ¬ ∃ classify : State b → State b → Prop, ∀ {u v : State b} {x : Action b},
        Next u x v → (classify u v ↔ Acknowledges u x db through) := by
  rintro ⟨classify, decides⟩
  have yes := (decides step).mpr ack
  rw [ack.unchanged step] at yes
  obtain ⟨_, _, _, _, impossible, _⟩ := (decides (Next.idle s)).mp yes
  cases impossible

/-- From any reachable acknowledgment, all patterns of re-emission and
    silence are legal on the same state trace. No fairness or external
    delivery assumption is part of the deployment machine. -/
theorem Acknowledges.schedules {V : Type} {b : Backend V} {run : Run (machine b)}
    {db : DatabaseId} {through k : Nat}
    (ack : Acknowledges (run.state k) (run.action k) db through) (emit : Nat → Bool) :
    ∃ other : Run (machine b),
      (∀ i, other.state i = run.state (min i k)) ∧
      (∀ i < k, other.action i = run.action i) ∧
      (∀ i, other.action (k + i) = if emit i then run.action k else .idle) ∧
      ∀ i, Acknowledges (other.state (k + i)) (other.action (k + i)) db through ↔ emit i = true := by
  have fixed : Next (run.state k) (run.action k) (run.state k) := by
    have step : Next (run.state k) (run.action k) (run.state (k + 1)) := run.next k
    rwa [ack.unchanged step] at step
  let label := fun i => if i < k then run.action i else if emit (i - k) then run.action k else .idle
  have next (i : Nat) :
      Next (run.state (min i k)) (label i) (run.state (min (i + 1) k)) := by
    by_cases earlier : i < k
    · simp only [label, ite_eq_left earlier, Nat.min_eq_left (Nat.le_of_lt earlier),
        Nat.min_eq_left (show i + 1 ≤ k by omega)]
      exact run.next i
    · simp only [label, ite_eq_right earlier, Nat.min_eq_right (Nat.le_of_not_gt earlier),
        Nat.min_eq_right (show k ≤ i + 1 by omega)]
      split
      · exact fixed
      · exact Next.idle _
  let other : Run (machine b) :=
    ⟨fun i => run.state (min i k), label, by simpa using run.initial, next⟩
  have atTail (i : Nat) : other.action (k + i) = if emit i then run.action k else .idle := by
    simp [other, label, show ¬ k + i < k by omega]
  refine ⟨other, fun _ => rfl, fun i h => ite_eq_left h, atTail, ?_⟩
  intro i
  rw [atTail]
  have same : other.state (k + i) = run.state k := by simp [other]
  rw [same]
  cases sample : emit i
  · simp [Acknowledges]
  · simp [ack]

/-- Acknowledgments require both the earlier write in this replica and
the journal's own readback of that digest. The read position cannot
exceed the issuing replica's applied position. No run origin is needed. -/
theorem Acknowledges.source {V : Type} {b : Backend V} {s t : State b} {a : Action b}
    {db : DatabaseId} {through : Nat} (ack : Acknowledges s a db through) (step : Next s a t) :
    ∃ node boot rs epoch digest,
      a = .replica db node (.reply (.readBack epoch through digest true)) ∧
      s.nodes node = .running boot rs ∧
      through ≤ (rs db).writer.applied ∧ (epoch, digest) ∈ (rs db).writes ∧
      (b.journal s.log db).observed ⟨node, boot⟩ (.readBack epoch through digest true) := by
  obtain ⟨n, command, k, rs, rfl, running, emitted⟩ := ack
  obtain ⟨e, d, rfl, applied⟩ := Database.Command.ack_source emitted
  exact ⟨n, k, rs, e, d, rfl, running, applied, step.replica_permits running⟩

#print axioms Database.Command.ack_iff
#print axioms Acknowledges.iff
#print axioms Acknowledges.unique
#print axioms Next.readback_iff
#print axioms Acknowledges.unchanged
#print axioms Acknowledges.state_insufficient
#print axioms Acknowledges.schedules
#print axioms Database.Command.ack_source
#print axioms Next.replica_permits
#print axioms Acknowledges.source

private theorem Request.consume_subsets {pending required remaining : List Request}
    (ok : Request.consume pending required = some remaining) :
    required ⊆ pending ∧ remaining ⊆ pending := by
  induction required generalizing pending with
  | nil =>
    simp [Request.consume] at ok
    subst remaining
    exact ⟨List.nil_subset _, List.Subset.refl _⟩
  | cons request rest ih =>
    by_cases present : request ∈ pending
    · have consumes : Request.consume (pending.erase request) rest = some remaining := by
        simpa [Request.consume, present] using ok
      obtain ⟨demand, left⟩ := ih consumes
      exact ⟨List.cons_subset.mpr ⟨present, List.Subset.trans demand List.erase_subset⟩,
        List.Subset.trans left List.erase_subset⟩
    · simp [Request.consume, present] at ok

def emitted {Value : Type} {backend : Backend Value} (s : State backend) : Action backend → List Request
  | .replica db node command =>
    match s.nodes node with
    | .running boot replicas => (command.step (replicas db) s.nextProposal).2.map (Request.mk db ⟨node, boot⟩)
    | .stopped _ => []
  | _ => []

theorem Next.pending_source {Value : Type} {backend : Backend Value}
    {s t : State backend} {action : Action backend} (step : Next s action t) {request : Request}
    (present : request ∈ t.pending) : request ∈ s.pending ∨ request ∈ emitted s action := by
  cases step with
  | log _ consumed => exact .inl ((Request.consume_subsets consumed).2 present)
  | replica running _ _ => simpa [State.applyCommand, emitted, running] using present
  | _ => exact .inl present

theorem Next.required_pending {Value : Type} {backend : Backend Value} {s t : State backend}
    {action : backend.Action} (step : Next s (.log action) t) : backend.requires s.log action t.log ⊆ s.pending := by
  cases step with
  | log _ consumed => exact (Request.consume_subsets consumed).1

/-- A log demand absent just before the preceding turn identifies that turn
as its source, even with unrelated requests in flight. -/
theorem adjacent_emission {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (time : Nat) {action : backend.Action} {request : Request}
    (fresh : request ∉ (run.state time).pending)
    (label : run.action (time + 1) = .log action)
    (required : request ∈ backend.requires (run.state (time + 1)).log action (run.state (time + 2)).log) :
    request ∈ emitted (run.state time) (run.action time) ∧
      request ∈ (run.state (time + 1)).pending := by
  have step := run.next (time + 1)
  rw [label] at step
  have pending := step.required_pending required
  exact ⟨((run.next time).pending_source pending).resolve_left fresh, pending⟩

theorem pending_previously_emitted {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {time : Nat} {request : Request} (present : request ∈ (run.state time).pending) :
    ∃ earlier < time, request ∈ emitted (run.state earlier) (run.action earlier) := by
  induction time with
  | zero =>
    have initiallyEmpty := run.initial.2.1
    simp [initiallyEmpty] at present
  | succ time ih =>
    rcases (run.next time).pending_source present with prior | justEmitted
    · obtain ⟨earlier, before, issued⟩ := ih prior
      exact ⟨earlier, Nat.lt_trans before (Nat.lt_succ_self _), issued⟩
    · exact ⟨time, Nat.lt_succ_self _, justEmitted⟩

theorem required_previously_emitted {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {time : Nat} {action : backend.Action} {request : Request}
    (label : run.action time = .log action)
    (required : request ∈ backend.requires (run.state time).log action (run.state (time + 1)).log) :
    ∃ earlier < time, request ∈ emitted (run.state earlier) (run.action earlier) := by
  have step := run.next time
  rw [label] at step
  exact pending_previously_emitted run (step.required_pending required)

/-- A head inquiry carries values read from the issuing replica in
that very step. No other command or projected writer effect emits one. -/
theorem emitted_head_iff {Value : Type} {b : Backend Value} {s : State b} {a : Action b}
    {db : DatabaseId} {id : SessionId} {seen applied invocation : Nat} :
    Request.mk db id (.head seen applied invocation) ∈ emitted s a ↔
      a = .replica db id.node .head ∧ ∃ rs, s.nodes id.node = .running id.boot rs ∧
        seen = (rs db).writer.seen ∧ applied = (rs db).writer.applied ∧
        invocation = (rs db).nextHead := by
  rcases id with ⟨node, boot⟩
  constructor
  · intro issued
    cases a with
    | replica database n command =>
      cases on : s.nodes n with
      | stopped => simp [emitted, on] at issued
      | running k rs =>
        simp only [emitted, on, List.mem_map, Request.mk.injEq, SessionId.mk.injEq] at issued
        obtain ⟨kind, has, rfl, ⟨rfl, rfl⟩, rfl⟩ := issued
        cases input : command.event with
        | none =>
          have : command = .head := by cases command <;> simp_all [Database.Command.event]
          subst command
          simp [Database.Command.step, Database.Command.event] at has
          exact ⟨rfl, rs, on, has⟩
        | some event =>
          simp only [Database.Command.step, input, List.mem_filterMap] at has
          obtain ⟨effect, _, projected⟩ := has
          cases effect with
          | append epoch position =>
            cases command <;> simp [Database.Command.logRequest, Option.bind_eq_some_iff] at projected
          | _ => simp [Database.Command.logRequest] at projected
    | _ => simp [emitted] at issued
  · rintro ⟨rfl, rs, running, rfl, rfl, rfl⟩
    simp [emitted, running, Database.Command.step, Database.Command.event]

#print axioms emitted_head_iff

private theorem Database.Command.claim_source {command : Database.Command} {replica : Database.Replica}
    {allocated epoch proposal : Nat} {guard : Writer.Guard}
    (issued : Request.Kind.claim epoch guard proposal ∈ (command.step replica allocated).2) :
    proposal = allocated ∧ ∃ event, command.event = some event ∧
      Writer.Session.Effect.claim epoch guard ∈ (Writer.Session.step replica.writer event).2 := by
  cases input : command.event with
  | none => simp [Database.Command.step, input] at issued
  | some event =>
    simp only [Database.Command.step, input, List.mem_filterMap] at issued
    obtain ⟨effect, occurs, projected⟩ := issued
    cases effect with
    | claim actualEpoch actualGuard =>
      cases projected
      exact ⟨rfl, event, rfl, occurs⟩
    | append actualEpoch position =>
      cases command <;> simp [Database.Command.logRequest, Option.bind_eq_some_iff] at projected
    | _ => simp [Database.Command.logRequest] at projected

theorem Next.proposal_mono {Value : Type} {backend : Backend Value} {s t : State backend}
    {action : Action backend} (step : Next s action t) : s.nextProposal ≤ t.nextProposal := by
  cases step with
  | replica =>
    unfold State.applyCommand
    split
    simp only
    split <;> omega
  | _ => exact Nat.le_refl _

theorem Next.emitted_claim_ticket {Value : Type} {backend : Backend Value} {s t : State backend}
    {action : Action backend} (step : Next s action t) {db : DatabaseId} {issuer : SessionId}
    {epoch proposal : Nat} {guard : Writer.Guard}
    (issued : Request.mk db issuer (.claim epoch guard proposal) ∈ emitted s action) :
    proposal = s.nextProposal ∧ proposal < t.nextProposal ∧ proposal ≤ maxProposal := by
  cases step with
  | @replica database node boot replicas command online _ within =>
    simp only [emitted, online, List.mem_map] at issued
    obtain ⟨kind, actionEmitted, same⟩ := issued
    have sameKind := congrArg Request.kind same
    change kind = .claim epoch guard proposal at sameKind
    subst kind
    have source := Database.Command.claim_source actionEmitted
    have allocated : ((command.step (replicas database) s.nextProposal).2.any Request.Kind.opens) = true :=
      List.any_eq_true.mpr ⟨_, actionEmitted, rfl⟩
    have bound := within allocated
    refine ⟨source.1, ?_, by simpa only [source.1] using bound⟩
    simp [State.applyCommand, allocated, source.1]
  | _ => simp [emitted] at issued

theorem proposal_monotone {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {earlier later : Nat} (ordered : earlier ≤ later) :
    (run.state earlier).nextProposal ≤ (run.state later).nextProposal := by
  induction ordered with
  | refl => exact Nat.le_refl _
  | @step later _ ih => exact Nat.le_trans ih (run.next later).proposal_mono

theorem claim_tickets_are_fresh {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {earlier later : Nat} (ordered : earlier < later) {dbA dbB : DatabaseId} {issuerA issuerB : SessionId}
    {epochA epochB proposalA proposalB : Nat} {guardA guardB : Writer.Guard}
    (first : Request.mk dbA issuerA (.claim epochA guardA proposalA) ∈ emitted (run.state earlier) (run.action earlier))
    (second : Request.mk dbB issuerB (.claim epochB guardB proposalB) ∈ emitted (run.state later) (run.action later)) :
    proposalA < proposalB := by
  have firstTicket := (run.next earlier).emitted_claim_ticket first
  have secondTicket := (run.next later).emitted_claim_ticket second
  rw [secondTicket.1]
  exact Nat.lt_of_lt_of_le firstTicket.2.1 (proposal_monotone run ordered)

private theorem Database.Command.ballot_source {command : Database.Command} {replica : Database.Replica}
    {allocated : Nat} {ticket : ClaimTicket} (active : (command.step replica allocated).1.ballot = some ticket) :
    replica.ballot = some ticket ∨ ∃ guard,
      Request.Kind.claim ticket.epoch guard ticket.proposal ∈ (command.step replica allocated).2 := by
  cases input : command.event with
  | none => exact .inl (by simpa [Database.Command.step, input] using active)
  | some event =>
    simp only [Database.Command.step, input] at active ⊢
    split at active
    · exact .inl active
    · rename_i selected found
      cases active
      obtain ⟨kind, issued, selects⟩ := List.exists_of_findSome?_eq_some found
      cases kind with
      | claim epoch guard proposal =>
        cases selects
        exact .inr ⟨guard, issued⟩
      | _ => cases selects

private theorem Database.Command.append_ballot {command : Database.Command} {replica : Database.Replica}
    {allocated epoch position proposal : Nat} {digest : Core.Digest}
    (issued : Request.Kind.append epoch position proposal digest ∈ (command.step replica allocated).2) :
    replica.ballot = some ⟨epoch, proposal⟩ := by
  cases input : command.event with
  | none => simp [Database.Command.step, input] at issued
  | some event =>
    simp only [Database.Command.step, input, List.mem_filterMap] at issued
    obtain ⟨effect, _, projected⟩ := issued
    cases effect with
    | append actualEpoch actualPosition =>
      cases command <;> simp [Database.Command.logRequest, Option.bind_eq_some_iff] at projected
      obtain ⟨ticket, owned, admitted⟩ := projected
      cases ticket
      simp_all
    | _ => simp [Database.Command.logRequest] at projected

private theorem Next.ballot_source {Value : Type} {backend : Backend Value}
    {s t : State backend} {action : Action backend} (step : Next s action t) {node : NodeId}
    {boot : Nat} {replicas : DatabaseId → Database.Replica} {db : DatabaseId} {ticket : ClaimTicket}
    (live : t.nodes node = .running boot replicas) (active : (replicas db).ballot = some ticket) :
    (∃ earlier, s.nodes node = .running boot earlier ∧ (earlier db).ballot = some ticket) ∨
      ∃ guard, Request.mk db ⟨node, boot⟩ (.claim ticket.epoch guard ticket.proposal) ∈ emitted s action := by
  cases step with
  | @crash target previous apps _ =>
    change update s.nodes target (.stopped previous) node = _ at live
    by_cases same : node = target
    · simp [same] at live
    · exact .inl ⟨replicas, by simpa [same] using live, active⟩
  | @restart target previous _ =>
    change update s.nodes target (.running (previous + 1) (fun _ => Database.freshReplica)) node = _ at live
    by_cases same : node = target
    · subst node
      rw [update_at] at live
      cases live
      cases active
    · exact .inl ⟨replicas, by simpa [same] using live, active⟩
  | @replica target key bootAt apps command online _ _ =>
    change update s.nodes key (.running bootAt
      (update apps target (command.step (apps target) s.nextProposal).1)) node = _ at live
    by_cases sameNode : node = key
    · subst node
      rw [update_at] at live
      cases live
      by_cases sameDb : db = target
      · subst db
        rw [update_at] at active
        rcases Database.Command.ballot_source active with earlier | ⟨guard, justEmitted⟩
        · exact .inl ⟨apps, online, earlier⟩
        · exact .inr ⟨guard, by simp only [emitted, online, List.mem_map]; exact ⟨_, justEmitted, rfl⟩⟩
      · rw [update_elsewhere _ sameDb] at active
        exact .inl ⟨apps, online, active⟩
    · exact .inl ⟨replicas, by simpa [sameNode] using live, active⟩
  | _ => exact .inl ⟨replicas, live, active⟩

theorem ballot_previously_claimed {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {time : Nat} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica}
    {db : DatabaseId} {ticket : ClaimTicket} (live : (run.state time).nodes node = .running boot replicas)
    (active : (replicas db).ballot = some ticket) :
    ∃ earlier < time, ∃ guard,
      Request.mk db ⟨node, boot⟩ (.claim ticket.epoch guard ticket.proposal) ∈
        emitted (run.state earlier) (run.action earlier) := by
  induction time generalizing replicas with
  | zero =>
    rw [run.initial.2.2.2 node] at live
    contradiction
  | succ time ih =>
    rcases (run.next time).ballot_source live active with ⟨_, prior, earlier⟩ | newlyClaimed
    · obtain ⟨start, bound, issued⟩ := ih prior earlier
      exact ⟨start, Nat.lt_trans bound (Nat.lt_succ_self _), issued⟩
    · exact ⟨time, Nat.lt_succ_self _, newlyClaimed⟩

theorem append_follows_claim {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {time : Nat} {db : DatabaseId} {issuer : SessionId} {epoch position proposal : Nat} {digest : Core.Digest}
    (issued : Request.mk db issuer (.append epoch position proposal digest) ∈ emitted (run.state time) (run.action time)) :
    ∃ earlier < time, ∃ guard,
      Request.mk db issuer (.claim epoch guard proposal) ∈ emitted (run.state earlier) (run.action earlier) := by
  cases action : run.action time with
  | replica target node command =>
    cases live : (run.state time).nodes node with
    | stopped _ => simp [emitted, live, action] at issued
    | running boot replicas =>
      simp only [action, emitted, live, List.mem_map] at issued
      obtain ⟨kind, submitted, attributed⟩ := issued
      cases attributed
      exact ballot_previously_claimed run live (Database.Command.append_ballot submitted)
  | _ => simp [emitted, action] at issued

namespace SuccessorClaim

variable {V : Type} {backend : Backend V} {s : State backend}
  {db : DatabaseId} {id : SessionId} {apps : DatabaseId → Database.Replica}

/-- The allocator supplies the proposal, while the follower's observation supplies
the predecessor version. Neither is chosen by the log transition. -/
theorem issue {v a : Nat} (guard : Writer.Guard)
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, v, a⟩)
    (room : v < 2 ^ 64 - 1) (ticket : s.nextProposal ≤ maxProposal) :
    let cmd := Database.Command.claim guard none
    let req := Request.mk db id (.claim (v + 1) guard s.nextProposal)
    let t := s.applyCommand db id apps cmd
    Next s (.replica db id.node cmd) t ∧ emitted s (.replica db id.node cmd) = [req] ∧
      t.pending = s.pending ++ [req] ∧ t.nextProposal = s.nextProposal + 1 ∧
      (cmd.step (apps db) s.nextProposal).1.ballot = some ⟨v + 1, s.nextProposal⟩ ∧
      (cmd.step (apps db) s.nextProposal).1.writer = ⟨.claiming (v + 1) none a, v + 1, a⟩ := by
  refine ⟨.replica live trivial (fun _ => ticket), ?_⟩
  simp [emitted, live, State.applyCommand, Database.Command.step, Database.Command.event,
    follower, Writer.Session.step, Writer.Session.nextEpoch, room, Database.Command.logRequest,
    Request.Kind.opens, Request.Kind.ticket]

theorem route {action : backend.Action} {log : backend.State} {epoch p : Nat} {guard : Writer.Guard}
    (pending : s.pending = [⟨db, id, .claim epoch guard p⟩])
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log = [⟨db, id, .claim epoch guard p⟩]) :
    Next s (.log action) { s with log, pending := [] } := by
  apply Next.log step
  simp [pending, demand, Request.consume]

/-- Admission requests ledger installation. It grants no append or serve effect. -/
theorem accept {epoch a cover proposal : Nat}
    (live : s.nodes id.node = .running id.boot apps)
    (waiting : (apps db).writer = ⟨.claiming epoch none a, epoch, a⟩)
    (ballot : (apps db).ballot = some ⟨epoch, proposal⟩) (covered : a ≤ cover)
    (observed : (backend.journal s.log db).observed id (.claimed epoch cover proposal)) :
    let cmd := Database.Command.reply (.claimed epoch cover proposal)
    Next s (.replica db id.node cmd) (s.applyCommand db id apps cmd) ∧
      (cmd.step (apps db) s.nextProposal).1.writer = ⟨.install epoch cover, epoch, a⟩ ∧
      (cmd.step (apps db) s.nextProposal).1.ballot = some ⟨epoch, proposal⟩ ∧
      cmd.effects (apps db) = [.ledgerInstall epoch] := by
  refine ⟨.replica live ⟨ballot, observed⟩ ?_, ?_⟩
  · simp [Database.Command.step, Database.Command.event,
      Database.Observation.event, waiting, Writer.Session.step, Writer.Session.claimAdmission,
      Writer.Session.handoffOk, Nat.not_lt.mpr covered, Database.Command.logRequest, ballot,
      List.filterMap_cons, List.filterMap_nil]
  · simp [Database.Command.step, Database.Command.effects, Database.Command.event,
      Database.Observation.event, waiting, Writer.Session.step, Writer.Session.claimAdmission,
      Writer.Session.handoffOk, Nat.not_lt.mpr covered, Database.Command.logRequest, ballot,
      List.filterMap_cons, List.filterMap_nil]

theorem reply_requires_origin {journal : Database.Journal V} {ledger : Option Ledger}
    {replica : Database.Replica} {epoch cover p : Nat}
    (active : replica.ballot = some ⟨epoch, p⟩) :
    (∀ q, q ≠ p → ¬ (Database.Command.reply (.claimed epoch cover q)).allows journal ledger id replica) ∧
    (¬ journal.observed id (.claimed epoch cover p) →
      ¬ (Database.Command.reply (.claimed epoch cover p)).allows journal ledger id replica) := by
  refine ⟨fun q different allowed => different ?_, fun missing allowed => missing allowed.2⟩
  exact congrArg ClaimTicket.proposal (Option.some.inj (allowed.1.symm.trans active))

/-- The demand removes just this call. The reply is a separate replica turn
at the same boot, with the remaining queue and allocation counter intact. -/
theorem respondKeeping {action : backend.Action} {log : backend.State}
    {epoch a cover p : Nat} {old : List Request}
    (live : s.nodes id.node = .running id.boot apps)
    (waiting : (apps db).writer = ⟨.claiming epoch none a, epoch, a⟩)
    (ballot : (apps db).ballot = some ⟨epoch, p⟩)
    (pending : s.pending = old ++ [⟨db, id, .claim epoch .none p⟩])
    (fresh : Request.mk db id (.claim epoch .none p) ∉ old)
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log = [⟨db, id, .claim epoch .none p⟩])
    (covered : a ≤ cover)
    (observed : (backend.journal log db).observed id (.claimed epoch cover p)) :
    let g := { s with log, pending := old }
    let cmd := Database.Command.reply (.claimed epoch cover p)
    let t := g.applyCommand db id apps cmd
    Next s (.log action) g ∧ Next g (.replica db id.node cmd) t ∧
      t.pending = old ∧ t.nextProposal = s.nextProposal ∧ t.store = s.store ∧ t.log = log ∧
      ∃ rs, t.nodes id.node = .running id.boot rs ∧
        (rs db).writer = ⟨.install epoch cover, epoch, a⟩ ∧ (rs db).ballot = some ⟨epoch, p⟩ := by
  intro g cmd t
  have paid : Next s (.log action) g := by
    apply Next.log step
    rw [pending, demand]
    exact Request.consume_fresh old _ fresh
  obtain ⟨reply, installed, retained, _⟩ :=
    accept (s := g) (db := db) (id := id) (apps := apps) live waiting ballot covered observed
  have silent : (cmd.step (apps db) g.nextProposal).2 = [] := by
    simp [cmd, Database.Command.step, Database.Command.event, Database.Observation.event,
      waiting, Writer.Session.step, Writer.Session.claimAdmission, Writer.Session.handoffOk,
      Nat.not_lt.mpr covered, Database.Command.logRequest]
  refine ⟨paid, reply, ?_, ?_, rfl, rfl,
    update apps db (cmd.step (apps db) g.nextProposal).1, ?_, ?_, ?_⟩
  · simp [t, State.applyCommand, silent, show g.pending = old from rfl]
  · simp only [t, State.applyCommand, silent] <;> rfl
  · exact update_at _ _ _
  · rw [update_at]
    exact installed
  · rw [update_at]
    exact retained

/-- Even a journal that observes both responses cannot install the old
proposal on a recycled node. The epoch and cover may also be replayed. -/
theorem delayed {epoch p e cover q : Nat}
    (live : s.nodes id.node = .running id.boot apps)
    (ballot : (apps db).ballot = some ⟨epoch, p⟩) (earlier : q < p) :
    ¬ ∃ t, Next s (.replica db id.node (.reply (.claimed e cover q))) t := by
  rintro ⟨t, edge⟩
  cases edge with
  | replica running allowed _ =>
    rw [live] at running
    cases running
    have same := congrArg ClaimTicket.proposal (Option.some.inj (allowed.1.symm.trans ballot))
    exact (Nat.ne_of_lt earlier) same

theorem earlier_ticket (run : Run (machine backend)) {i j epoch p : Nat} {guard : Writer.Guard}
    (before : i < j)
    (issued : Request.mk db id (.claim epoch guard p) ∈ emitted (run.state i) (run.action i)) :
    p < (run.state j).nextProposal :=
  Nat.lt_of_lt_of_le ((run.next i).emitted_claim_ticket issued).2.1 (proposal_monotone run before)

theorem pending_lower (run : Run (machine backend)) {j epoch p : Nat} {guard : Writer.Guard}
    (queued : Request.mk db id (.claim epoch guard p) ∈ (run.state j).pending) :
    p < (run.state j).nextProposal := by
  obtain ⟨i, before, issued⟩ := pending_previously_emitted run queued
  exact earlier_ticket run before issued

private def incarnation : Node (DatabaseId → Database.Replica) → Nat
  | .stopped boot | .running boot _ => boot

private theorem incarnation_mono {t : State backend} {action : Action backend}
    (step : Next s action t) (node : NodeId) :
    incarnation (s.nodes node) ≤ incarnation (t.nodes node) := by
  cases step with
  | @crash target boot rs live =>
    by_cases same : node = target <;> simp [same, live, incarnation]
  | @restart target boot stopped =>
    by_cases same : node = target <;> simp [same, stopped, incarnation]
  | @replica db target boot rs cmd live _ _ =>
    by_cases same : node = target <;> simp [State.applyCommand, same, live, incarnation]
  | _ => exact Nat.le_refl _

private theorem pending_boot (run : Run (machine backend)) {i : Nat} {r : Request}
    (queued : r ∈ (run.state i).pending) :
    r.issuer.boot ≤ incarnation ((run.state i).nodes r.issuer.node) := by
  induction i with
  | zero => simp [run.initial.2.1] at queued
  | succ i ih =>
    refine Nat.le_trans ?_ (incarnation_mono (run.next i) r.issuer.node)
    rcases (run.next i).pending_source queued with prior | sent
    · exact ih prior
    · cases action : run.action i with
      | replica db node cmd =>
        cases live : (run.state i).nodes node with
        | stopped => simp [emitted, action, live] at sent
        | running boot rs =>
          simp only [emitted, action, live, List.mem_map] at sent
          obtain ⟨kind, _, rfl⟩ := sent
          simp [live, incarnation]
      | _ => simp [emitted, action] at sent

/-- At the pre-crash cut neither a freshness comparison nor a census of
outstanding invocations is needed from the environment. The active ballot
identifies an earlier issue and no request yet belongs to the next boot. -/
theorem restart_inputs (run : Run (machine backend)) {i node boot epoch p : Nat}
    (live : (run.state i).nodes node = .running boot apps)
    (ballot : (apps db).ballot = some ⟨epoch, p⟩) :
    p < (run.state i).nextProposal ∧
      ∀ r ∈ (run.state i).pending, r.issuer ≠ ⟨node, boot + 1⟩ := by
  obtain ⟨j, before, _, issued⟩ := ballot_previously_claimed run live ballot
  refine ⟨earlier_ticket run before issued, ?_⟩
  intro r queued same
  have bound := pending_boot run queued
  rw [same] at bound
  change boot + 1 ≤ incarnation ((run.state i).nodes node) at bound
  rw [live] at bound
  exact Nat.not_succ_le_self boot bound

/-- A sampled head is paid for by a real inquiry, even in the presence of
delayed calls from earlier boots. Sampling does not allocate a proposal. -/
theorem inquire {action : backend.Action} {log : backend.State} {a : Nat}
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, 0, a⟩) (first : (apps db).nextHead = 0)
    (unused : ∀ r ∈ s.pending, r.issuer ≠ id)
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log = [⟨db, id, .head 0 a 0⟩]) :
    let asked := s.applyCommand db id apps .head
    let sampled := { asked with log, pending := s.pending }
    Next s (.replica db id.node .head) asked ∧
      emitted s (.replica db id.node .head) = [⟨db, id, .head 0 a 0⟩] ∧
      asked.pending = s.pending ++ [⟨db, id, .head 0 a 0⟩] ∧
      Next asked (.log action) sampled ∧ sampled.nextProposal = s.nextProposal ∧
      sampled.nodes id.node = .running id.boot
        (update apps db { apps db with nextHead := 1 }) := by
  intro asked sampled
  have queued : asked.pending = s.pending ++ [⟨db, id, .head 0 a 0⟩] := by
    simp [asked, State.applyCommand, Database.Command.step, Database.Command.event, follower, first]
  refine ⟨.replica live trivial (by intro h; cases h), ?_, queued, ?_, ?_, ?_⟩
  · simp [emitted, live, Database.Command.step, Database.Command.event, follower, first]
  · apply Next.log (s := asked) step
    change Request.consume asked.pending (backend.requires s.log action log) = some s.pending
    rw [queued, demand]
    exact Request.consume_fresh _ _ (fun member => unused _ member rfl)
  · rfl
  · simp [sampled, asked, State.applyCommand, Database.Command.step, Database.Command.event, first]

end SuccessorClaim

end RTDB.System.Compose
