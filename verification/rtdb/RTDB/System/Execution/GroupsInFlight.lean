import RTDB.System.Compose.ControlEmission
import RTDB.System.Compose.RecordedWitness
import RTDB.Writer.Safety

set_option autoImplicit false

/-!
# A deployment with several groups in flight

The writer of the composed model sends as the shipped one does: a group goes out behind the last position sent, while the
groups before it are still in flight (`Writer.Session.step`). It applies only what the journal holds (`applied_was_held`),
and it acknowledges only what it applied.

`two_in_flight` is a run in which two groups go out before anything of them is applied, and the log takes both. Over
Logkeeper `both_written` gives the two moves of the log: both records are written and neither is committed. Until
23 December 2026 the model sent an append only from the applied position, and such a deployment had no run in it.

Lean was not run on this file.
-/

namespace RTDB.System.Execution.GroupsInFlight

open RTDB.System.Compose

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
      | claim _ _ | installed _ | submit _ _ _ _ | failed _ | head => cases observed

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

/-- An append of the writer at `epoch` is for a position behind everything it has sent. -/
theorem append_behind_sent {command : Database.Command} {replica : Database.Replica}
    {allocated epoch position proposal : Nat} {digest : Core.Digest}
    (issued : Request.Kind.append epoch position proposal digest ∈ (command.step replica allocated).2) :
    ∃ cover flight, replica.writer.phase = .writable epoch cover flight ∧
      Writer.Session.sentEnd flight replica.writer.applied < position := by
  cases input : command.event with
  | none => simp [Database.Command.step, input] at issued
  | some event =>
    simp only [Database.Command.step, input, List.mem_filterMap] at issued
    obtain ⟨effect, sent, asked⟩ := issued
    cases effect with
    | append sentEpoch sentPosition =>
      obtain ⟨cover, flight, _, _, phase, _, _, after, _⟩ :=
        Writer.Safety.append_behind_sent replica.writer event sentEpoch sentPosition sent
      obtain ⟨sameEpoch, samePosition, _⟩ := Database.Command.logRequest_append asked
      subst sameEpoch
      subst samePosition
      exact ⟨cover, flight, phase, after⟩
    | _ => simp [Database.Command.logRequest] at asked

open SuccessorAppend (request) in
/-- **Two groups in flight.** A ready writer sends `f` and, with nothing applied, `g` behind it. The log then takes both
requests. The writer still stands at the position it started from. -/
theorem two_in_flight (s : State backend) (db : DatabaseId) (session : SessionId)
    (apps : DatabaseId → Database.Replica) (epoch cover proposal : Nat) (f g : Core.Framed V)
    (a b : backend.Action) (mid last : backend.State)
    (ready : ControlEmission.Ready s db session apps epoch cover proposal) (quiet : s.pending = [])
    (room : (backend.journal s.log db).view.head + 1 < 2 ^ 64 - 1)
    (first : backend.machine.next s.log a mid) (second : backend.machine.next mid b last)
    (takesFirst : backend.requires s.log a mid =
      [request db session epoch (backend.journal s.log db).view.head proposal f])
    (takesSecond : backend.requires mid b last =
      [request db session epoch ((backend.journal s.log db).view.head + 1) proposal g]) :
    let n := (backend.journal s.log db).view.head
    ∃ s1 s2 s3 s4 : State backend, ∃ after : DatabaseId → Database.Replica,
      Next s (.replica db session.node (.submit n f.stored.digest)) s1 ∧
      Next s1 (.replica db session.node (.submit (n + 1) g.stored.digest)) s2 ∧
      Next s2 (.log a) s3 ∧ Next s3 (.log b) s4 ∧
      s4.log = last ∧ s4.pending = [] ∧ s4.nodes session.node = .running session.boot after ∧
      (after db).writer.phase = .writable epoch cover [n + 1, n + 2] ∧ (after db).writer.applied = n := by
  intro n
  let one : Database.Replica :=
    { apps db with writer := { (apps db).writer with phase := .writable epoch cover [n + 1] },
                   writes := (apps db).writes ++ [(epoch, f.stored.digest)] }
  let two : Database.Replica :=
    { one with writer := { one.writer with phase := .writable epoch cover [n + 1, n + 2] },
               writes := one.writes ++ [(epoch, g.stored.digest)] }
  let sendFirst := Database.Command.submit n f.stored.digest
  let sendSecond := Database.Command.submit (n + 1) g.stored.digest
  have sentFirst : sendFirst.step (apps db) s.nextProposal =
      (one, [.append epoch (n + 1) proposal f.stored.digest]) :=
    Database.Command.submit_step (apps db) n f.stored.digest s.nextProposal epoch cover [] proposal ready.phase
      ready.cursor (Nat.lt_of_succ_lt room) ready.ballot
  let s1 := s.applyCommand db session apps sendFirst
  let apps1 := update apps db (sendFirst.step (apps db) s.nextProposal).1
  have holdsOne : apps1 db = one := (update_at _ _ _).trans (congrArg Prod.fst sentFirst)
  have sentSecond : sendSecond.step (apps1 db) s1.nextProposal =
      (two, [.append epoch (n + 2) proposal g.stored.digest]) := by
    rw [holdsOne]
    exact Database.Command.submit_step one (n + 1) g.stored.digest s1.nextProposal epoch cover [n + 1] proposal rfl rfl
      room ready.ballot
  let s2 := s1.applyCommand db session apps1 sendSecond
  let apps2 := update apps1 db (sendSecond.step (apps1 db) s1.nextProposal).1
  have holdsTwo : apps2 db = two := (update_at _ _ _).trans (congrArg Prod.fst sentSecond)
  have liveOne : s1.nodes session.node = .running session.boot apps1 := update_at _ _ _
  have liveTwo : s2.nodes session.node = .running session.boot apps2 := update_at _ _ _
  let asksFirst := request db session epoch n proposal f
  let asksSecond := request db session epoch (n + 1) proposal g
  have pendingOne : s1.pending = [asksFirst] := by
    simp [s1, State.applyCommand, sentFirst, quiet, asksFirst, request]
  have pendingTwo : s2.pending = [asksFirst, asksSecond] := by
    simp [s2, State.applyCommand, sentSecond, pendingOne, asksSecond, request]
  let s3 : State backend := { s2 with log := mid, pending := [asksSecond] }
  let s4 : State backend := { s3 with log := last, pending := [] }
  refine ⟨s1, s2, s3, s4, apps2, .replica ready.running trivial ?_, .replica liveOne trivial ?_,
    .log first ?_, .log second ?_, rfl, rfl, liveTwo, ?_, ?_⟩
  · exact fun opens => absurd
      ((congrArg (fun out => out.2.any Request.Kind.opens) sentFirst).symm.trans opens) Bool.false_ne_true
  · exact fun opens => absurd
      ((congrArg (fun out => out.2.any Request.Kind.opens) sentSecond).symm.trans opens) Bool.false_ne_true
  · change Request.consume s2.pending (backend.requires s.log a mid) = some [asksSecond]
    rw [pendingTwo, takesFirst]
    simp [Request.consume, asksFirst, n]
  · change Request.consume [asksSecond] (backend.requires mid b last) = some []
    rw [takesSecond]
    simp [Request.consume, asksSecond, n]
  · exact congrArg (fun r : Database.Replica => r.writer.phase) holdsTwo
  · exact (congrArg (fun r : Database.Replica => r.writer.applied) holdsTwo).trans ready.cursor

section Logkeeper

open LogkeeperWitness (Scene Keeper hash genesis1 k6 k7 firstAppend secondAppend)
open RecordedWitness (svc unasked claimed)

variable (c : Scene V)

/-- The log service right after the claim, after the first write, and after the second. -/
def opened : RecordedJournal.Service Nat V Nat := svc k6 unasked claimed
def firstWritten : RecordedJournal.Service Nat V Nat := svc (k7 c) unasked claimed
def bothWritten : RecordedJournal.Service Nat V Nat :=
  svc (LogkeeperJournal.written (k7 c) 1 (some c.second)) unasked claimed

/-- Logkeeper takes the second write while the first is uncommitted. -/
theorem both_written :
    RecordedJournal.Moves hash [] c.home id opened (.serve (firstAppend c)) (firstWritten c) ∧
      RecordedJournal.Moves hash [] c.home id (firstWritten c) (.serve (secondAppend c)) (bothWritten c) ∧
      (bothWritten c).log.keeper.wlen 1 = 2 ∧ (bothWritten c).log.keeper.wcommit 1 = 0 :=
  ⟨RecordedJournal.Moves.append _ c.writer 0 c.first.stored.digest 1 genesis1 5 c.first rfl rfl rfl
      (Nat.le_of_ble_eq_true rfl) rfl,
    RecordedJournal.Moves.append _ c.writer 0 c.second.stored.digest 1 genesis1 5 c.second rfl rfl rfl
      (Nat.le_of_ble_eq_true rfl) rfl,
    rfl, rfl⟩

/-- **Two groups in flight over Logkeeper.** A writer that is ready behind the claim of the witness, with an empty journal,
sends both transactions. The deployment ends with both records written, none committed and none applied. -/
theorem two_in_flight_over_logkeeper
    {others : Keeper V → SessionId → Database.Observation → Prop}
    (s : State (RecordedJournal.backend hash [] c.home id others)) (apps : DatabaseId → Database.Replica) (cover : Nat)
    (ready : ControlEmission.Ready s c.home c.writer apps 1 cover 0) (quiet : s.pending = [])
    (stands : s.log = opened)
    (empty : ((RecordedJournal.backend hash [] c.home id others).journal s.log c.home).view.head = 0) :
    ∃ s1 s2 s3 s4 : State (RecordedJournal.backend hash [] c.home id others),
      ∃ after : DatabaseId → Database.Replica,
      Next s (.replica c.home c.writer.node (.submit 0 c.first.stored.digest)) s1 ∧
      Next s1 (.replica c.home c.writer.node (.submit 1 c.second.stored.digest)) s2 ∧
      Next s2 (.log (.serve (firstAppend c))) s3 ∧ Next s3 (.log (.serve (secondAppend c))) s4 ∧
      s4.log = bothWritten c ∧ s4.nodes c.writer.node = .running c.writer.boot after ∧
      (after c.home).writer.phase = .writable 1 cover [1, 2] ∧ (after c.home).writer.applied = 0 := by
  obtain ⟨takeFirst, takeSecond, _, _⟩ := both_written c
  have found := two_in_flight s c.home c.writer apps 1 cover 0 c.first c.second
    (.serve (firstAppend c)) (.serve (secondAppend c)) (firstWritten c) (bothWritten c) ready quiet
    (by rw [empty]; decide) (by rw [stands]; exact takeFirst) takeSecond
    (by rw [empty]; rfl) (by rw [empty]; rfl)
  dsimp only at found
  rw [empty] at found
  obtain ⟨s1, s2, s3, s4, after, sendFirst, sendSecond, logFirst, logSecond, log, _, live, phase, applied⟩ := found
  exact ⟨s1, s2, s3, s4, after, sendFirst, sendSecond, logFirst, logSecond, log, live, phase, applied⟩

end Logkeeper

#print axioms append_behind_sent
#print axioms two_in_flight
#print axioms both_written
#print axioms two_in_flight_over_logkeeper

end RTDB.System.Execution.GroupsInFlight
