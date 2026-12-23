import RTDB.System.Compose.RecordedJournal
import RTDB.System.Discharge.Requests
import RTDB.Writer.Safety

set_option autoImplicit false

/-!
# The composed model has one append in flight

`Writer.Session.step` sends an append only from the applied position, and a session applies only what the journal holds.
So the append at `p + 1` is sent after an earlier journal held `p` (`append_waits`). The shipped writer does not wait: a
burst sends the next group while the ones before it are in flight (`burst_step::may_send`).

A backend that asks for the request of each append, as the ones over Logkeeper do, then has no run in which two groups are
in flight (`second_in_flight_is_no_run`). Their journal ends at the last committed record. So no choice of idle steps and
no later view of the session helps: the second write stands in the keepers' log before the first is committed.

What is proved of `Compose.machine` therefore speaks of a deployment only while it has one group in flight. A statement over
a log trace (`LogkeeperJournal.Trace`, `RecordedRun.realizes`, `CommitStep`, `OneRun`) asks for no request and holds of
every log. Lean was not run on this file.
-/

namespace RTDB.System.Execution.OneInFlight

open RTDB.System.Compose
open RTDB.System.Discharge (RequiredAt)

variable {V : Type} {backend : Backend V}

private theorem event_applied (s : Writer.Session.State) (event : Writer.Session.Event) :
    (Writer.Session.step s event).1.applied ≤ s.applied ∨
      ∃ through, event = .applied through ∧ (Writer.Session.step s event).1.applied ≤ max s.applied through := by
  cases event with
  | applied through =>
    refine .inr ⟨through, rfl, ?_⟩
    cases phase : s.phase <;> simp [Writer.Session.step, phase, Writer.Session.ready_eq, Nat.le_max_left]
    all_goals repeat' first | (solve | simp_all) | split
  | _ =>
    refine .inl ?_
    cases phase : s.phase <;> simp [Writer.Session.step, phase, Writer.Session.ready_eq]
    all_goals repeat' first | (solve | simp_all) | split

/-- A command applies nothing beyond what the replica had and what the journal holds. -/
theorem command_applied {journal : Database.Journal V} {ledger : Option Ledger} {id : SessionId}
    {replica : Database.Replica} {command : Database.Command} (allowed : command.allows journal ledger id replica)
    (proposal : Nat) :
    (command.step replica proposal).1.writer.applied ≤ max replica.writer.applied journal.view.head := by
  unfold Database.Command.step
  cases observed : command.event with
  | none => exact Nat.le_max_left _ _
  | some event =>
    change (Writer.Session.step replica.writer event).1.applied ≤ max replica.writer.applied journal.view.head
    rcases event_applied replica.writer event with kept | ⟨through, same, reached⟩
    · exact Nat.le_trans kept (Nat.le_max_left _ _)
    · subst same
      refine Nat.le_trans reached (Nat.max_le.mpr ⟨Nat.le_max_left _ _, ?_⟩)
      cases command with
      | checkpoint cut =>
        cases observed
        exact Nat.le_trans allowed.2.2.2 (Nat.le_max_right _ _)
      | replay cut =>
        cases observed
        exact Nat.le_trans allowed.2.2 (Nat.le_max_right _ _)
      | reply observation => cases observation <;> cases observed
      | claim _ _ | installed _ | submit _ _ | head => cases observed

private theorem step_applied {s t : State backend} {action : Action backend} (step : Next s action t)
    {db : DatabaseId} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica}
    (live : t.nodes node = .running boot replicas) :
    (replicas db).writer.applied ≤ (backend.journal s.log db).view.head ∨
      ∃ before earlier, s.nodes node = .running before earlier ∧
        (replicas db).writer.applied ≤ (earlier db).writer.applied := by
  cases step with
  | @crash target old apps running =>
    by_cases same : node = target
    · subst node
      simp only [update_at] at live
      cases live
    · exact .inr ⟨boot, replicas, by simpa only [update_elsewhere _ same] using live, Nat.le_refl _⟩
  | @restart target old stopped =>
    by_cases same : node = target
    · subst node
      simp only [update_at] at live
      cases live
      exact .inl (Nat.zero_le _)
    · exact .inr ⟨boot, replicas, by simpa only [update_elsewhere _ same] using live, Nat.le_refl _⟩
  | @replica target owner old apps command running allowed _ =>
    change update s.nodes owner
      (.running old (update apps target (command.step (apps target) s.nextProposal).1)) node = .running boot replicas at live
    by_cases same : node = owner
    · subst node
      rw [update_at] at live
      cases live
      by_cases own : db = target
      · subst db
        rw [update_at]
        have bound := command_applied allowed s.nextProposal
        rcases Nat.le_total (apps target).writer.applied (backend.journal s.log target).view.head with less | more
        · exact .inl (by rwa [Nat.max_eq_right less] at bound)
        · exact .inr ⟨_, _, running, by rwa [Nat.max_eq_left more] at bound⟩
      · exact .inr ⟨_, _, running, by rw [update_elsewhere _ own]; exact Nat.le_refl _⟩
    · exact .inr ⟨boot, replicas, by simpa only [update_elsewhere _ same] using live, Nat.le_refl _⟩
  | _ => exact .inr ⟨boot, replicas, live, Nat.le_refl _⟩

/-- What a session has applied, an earlier journal held. A declared loss may have cut it since. -/
theorem applied_was_held (run : Run (machine backend)) (db : DatabaseId) {time : Nat} {node : NodeId} {boot : Nat}
    {replicas : DatabaseId → Database.Replica} (live : (run.state time).nodes node = .running boot replicas) :
    ∃ earlier ≤ time, (replicas db).writer.applied ≤ (backend.journal (run.state earlier).log db).view.head := by
  induction time generalizing boot replicas with
  | zero =>
    rw [run.initial.2.2.2 node] at live
    cases live
  | succ time ih =>
    rcases step_applied (db := db) (run.next time) live with held | ⟨before, earlier, running, less⟩
    · exact ⟨time, Nat.le_succ _, held⟩
    · obtain ⟨at_, prior, held⟩ := ih running
      exact ⟨at_, Nat.le_trans prior (Nat.le_succ _), Nat.le_trans less held⟩

/-- An append is sent for the position after the applied one. -/
theorem append_position {command : Database.Command} {replica : Database.Replica}
    {allocated epoch position proposal : Nat} {digest : Core.Digest}
    (issued : Request.Kind.append epoch position proposal digest ∈ (command.step replica allocated).2) :
    position = replica.writer.applied + 1 := by
  cases input : command.event with
  | none => simp [Database.Command.step, input] at issued
  | some event =>
    simp only [Database.Command.step, input, List.mem_filterMap] at issued
    obtain ⟨effect, sent, projected⟩ := issued
    cases effect with
    | append actualEpoch actualPosition =>
      have next := Writer.Safety.resolve_basis replica.writer event actualEpoch actualPosition sent
      cases command <;> simp [Database.Command.logRequest, Option.bind_eq_some_iff] at projected
      obtain ⟨ticket, _, admitted⟩ := projected
      simp_all
    | _ => simp [Database.Command.logRequest] at projected

/-- The log takes the append at `position` only after an earlier journal held every position below it. -/
theorem append_waits (run : Run (machine backend)) {time : Nat} {db : DatabaseId} {issuer : SessionId}
    {epoch position proposal : Nat} {digest : Core.Digest}
    (taken : RequiredAt run time ⟨db, issuer, .append epoch position proposal digest⟩) :
    ∃ earlier < time, position ≤ (backend.journal (run.state earlier).log db).view.head + 1 := by
  obtain ⟨sent, before, issued⟩ := taken.origin
  cases action : run.action sent with
  | replica target node command =>
    cases live : (run.state sent).nodes node with
    | stopped => simp [Discharge.Emits, emitted, action, live] at issued
    | running boot replicas =>
      simp only [Discharge.Emits, emitted, action, live, List.mem_map] at issued
      obtain ⟨kind, sentKind, same⟩ := issued
      cases same
      obtain ⟨earlier, prior, held⟩ := applied_was_held run target live
      rw [append_position sentKind]
      exact ⟨earlier, Nat.lt_of_le_of_lt prior before, Nat.succ_le_succ held⟩
  | _ => simp [Discharge.Emits, emitted, action] at issued

section Logkeeper

variable {W D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D (Database.Slot V)} {d0 : D} {home : DatabaseId}
  {stored : Nat → Nat}
  {others : _root_.Logkeeper.Ideal.Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- **No run over Logkeeper has two groups in flight.** While no journal has yet held `position`, the writer's write behind
it is no step of the composed model. In the shipped writer that is the second group of a burst. -/
theorem second_in_flight_is_no_run (run : Run (machine (RecordedJournal.backend H d0 home stored others))) {time : Nat}
    {db : DatabaseId} {position : Nat}
    (uncommitted : ∀ earlier < time, ((run.state earlier).database db).journal.view.head < position)
    (issuer : SessionId) (epoch proposal : Nat) (digest : Core.Digest) :
    run.action time ≠ .log (.serve ⟨db, issuer, .append epoch (position + 1) proposal digest⟩) := by
  intro taken
  obtain ⟨earlier, before, held⟩ := append_waits run (time := time) (db := db) (issuer := issuer) (epoch := epoch)
    (position := position + 1) (proposal := proposal) (digest := digest)
    ⟨_, taken, by rw [RecordedJournal.requires_serve]; exact List.mem_singleton.mpr rfl⟩
  exact Nat.lt_irrefl _ (Nat.lt_of_lt_of_le (uncommitted earlier before) (Nat.le_of_succ_le_succ held))

end Logkeeper

#print axioms append_waits
#print axioms second_in_flight_is_no_run

end RTDB.System.Execution.OneInFlight
