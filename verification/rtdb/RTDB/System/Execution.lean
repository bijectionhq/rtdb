import RTDB.Read.Changes
import RTDB.Recovery.Install
import RTDB.System.Compose.Deployment

set_option autoImplicit false

namespace RTDB.System.Execution

open Compose

private def eventCursor (s : Writer.Session.State) (event : Writer.Session.Event) : Nat :=
  match event with
  | .applied through => max s.applied through
  | _ => s.applied

private theorem event_applied_bound (s : Writer.Session.State) (event : Writer.Session.Event) :
    (Writer.Session.step s event).1.applied ≤ eventCursor s event := by
  cases phase : s.phase <;> cases event <;>
    simp [Writer.Session.step, phase, eventCursor, Writer.Session.ready_eq, Nat.le_max_left]
  all_goals repeat' first | (solve | simp_all) | split

private theorem command_applied_bound {Value : Type} {journal : Database.Journal Value}
    {ledger : Option Ledger} {id : SessionId} {replica : Database.Replica} {command : Database.Command}
    (allowed : command.allows journal ledger id replica) (previous : replica.writer.applied ≤ journal.view.head)
    (proposal : Nat) : (command.step replica proposal).1.writer.applied ≤ journal.view.head := by
  unfold Database.Command.step
  cases observed : command.event with
  | none => exact previous
  | some event =>
    change (Writer.Session.step replica.writer event).1.applied ≤ journal.view.head
    apply Nat.le_trans (event_applied_bound replica.writer event)
    cases command <;> simp [Database.Command.event] at observed
    case reply observation =>
      cases observation <;> simp [Database.Observation.event] at observed <;>
        subst event <;> exact previous
    case replay through =>
      subst event
      exact Nat.max_le.mpr ⟨previous, allowed.2.2⟩
    all_goals subst event; exact previous

private def AppliedWithin {Value : Type} (state : Database.State Value) : Prop :=
  ∀ node boot replica, state.replicas node = .running boot replica → replica.writer.applied ≤ state.journal.view.head

private theorem database_step_applied {Value : Type} {before after : Database.State Value}
    {action : Database.Action} (step : Database.Next before action after) (prior : AppliedWithin before) :
    AppliedWithin after := by
  intro node boot replica runningAfter
  cases step with
  | journal grows => exact Nat.le_trans (prior node boot replica runningAfter) grows.1.length_le
  | idle | ledger _ _ _ => exact prior node boot replica runningAfter
  | @crash target oldBoot oldReplica running =>
    by_cases same : node = target
    · subst node
      simp only [update_at] at runningAfter
      cases runningAfter
    · exact prior node boot replica (by simpa only [update_elsewhere _ same] using runningAfter)
  | @restart target oldBoot stopped =>
    by_cases same : node = target
    · subst node
      simp only [update_at] at runningAfter
      cases runningAfter
      exact Nat.zero_le _
    · exact prior node boot replica (by simpa only [update_elsewhere _ same] using runningAfter)
  | @replica target oldBoot oldReplica command proposal running allowed =>
    by_cases same : node = target
    · subst node
      have bounded := command_applied_bound allowed (prior target oldBoot oldReplica running) proposal
      simp only [update_at] at runningAfter
      cases runningAfter
      exact bounded
    · exact prior node boot replica (by simpa only [update_elsewhere _ same] using runningAfter)

/-- Every running replica's applied cursor stays within its own published journal. -/
theorem applied_within_history {Value : Type} (run : Run (Database.machine Value)) (time : Nat)
    {node : NodeId} {boot : Nat} {replica : Database.Replica}
    (running : (run.state time).replicas node = .running boot replica) :
    replica.writer.applied ≤ (run.state time).journal.view.head := by
  suffices all : ∀ t, AppliedWithin (run.state t) from all time node boot replica running
  intro t
  induction t with
  | zero =>
    intro n b r active
    rw [run.initial n] at active
    cases active
  | succ t ih => exact database_step_applied (run.next t) ih

theorem equal_applied_cuts_agree {Value Output : Type} (run : Run (Database.machine Value))
    (fold : Core.Machine Output (Core.Batch Value)) {earlier later : Nat} (ordered : earlier ≤ later)
    {node : NodeId} {boot : Nat} {first last : Database.Replica}
    (running : (run.state earlier).replicas node = .running boot first)
    (same : first.writer.applied = last.writer.applied) :
    Database.applied (run.state earlier) first.writer fold = Database.applied (run.state later) last.writer fold := by
  have growing : (run.state earlier).journal.view.Grows (run.state later).journal.view := by
    induction ordered with
    | refl => exact ⟨List.prefix_rfl, Nat.le_refl _⟩
    | @step time _ ih =>
      have next := (run.next time).grows
      exact ⟨ih.1.trans next.1, Nat.le_trans ih.2 next.2⟩
  rw [Database.applied_stable first.writer fold growing (applied_within_history run earlier running)]
  simp only [Database.applied, same]

abbrev LedgerReady (ledger : Option Ledger) : Prop :=
  ∀ current, ledger = some current → current.image.inv ∧ current.image.recovery

private theorem ledger_update_ready {before after : Option Ledger} {action : Ledger.Action}
    (step : Ledger.Next before action after) (prior : LedgerReady before) : LedgerReady after := by
  cases step with
  | update success =>
    rintro current ⟨rfl⟩
    have checked := Reclaim.apply_sound success
    exact ⟨checked.1, checked.2.1 (prior _ rfl).2⟩
  | lostCAS _ | refused _ => exact prior

private theorem ledger_step_ready {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend}
    (step : Next before action after) (db : DatabaseId)
    (prior : LedgerReady (before.store.ledgers db)) : LedgerReady (after.store.ledgers db) := by
  cases step with
  | @ledger target node boot replicas updateAction ledger running allowed advanced =>
    by_cases same : db = target
    · subst db
      simpa only [Store.updateLedger, update_at] using ledger_update_ready advanced prior
    · simpa only [Store.updateLedger, update_elsewhere _ same] using prior
  | object _ advanced => simpa only [advanced.ledgers_unchanged] using prior
  | _ => exact prior

/-- Each present ledger preserves its Reclaim invariant and an existing recovery root. -/
theorem ledger_stays_ready {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (initial : LedgerReady ((run.state 0).store.ledgers db)) :
    ∀ time, LedgerReady ((run.state time).store.ledgers db) := by
  intro time
  induction time with
  | zero => exact initial
  | succ time ih => exact ledger_step_ready (run.next time) db ih

private theorem object_deletion_requires_grant {Value : Type} {backend : Backend Value}
    {before after : State backend} {node : NodeId} {key : ObjectKey}
    (step : Next before (.object node (.delete key)) after) :
    ∃ ledger, before.store.ledgers key.incarnation = some ledger ∧ ledger.image.granted (.obj key) := by
  cases step with
  | object _ deletion =>
    cases deletion with
    | delete authorized granted => exact ⟨_, authorized, granted⟩

/-- A deletion checks its grant at the same ledger revision that determines reachability. -/
theorem reachable_object_is_not_deleted {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) {node : NodeId} {key : ObjectKey} {time : Nat} {ledger : Ledger}
    (initial : LedgerReady ((run.state 0).store.ledgers key.incarnation))
    (current : (run.state time).store.ledgers key.incarnation = some ledger)
    (reached : ledger.image.reach (.obj key)) : run.action time ≠ .object node (.delete key) := by
  intro deleted
  have step := run.next time
  rw [deleted] at step
  obtain ⟨granting, authorized, granted⟩ := object_deletion_requires_grant step
  rw [current] at authorized
  cases authorized
  exact (ledger_stays_ready run key.incarnation initial time ledger current).1.1 _ reached (Or.inl granted)

section Recovery

open Core

private def frameEntry {Value : Type} : Option (Framed Value) → Option (Entry Value) :=
  Option.map fun frame => frame.stored.entry

private def applySlot {Value Output : Type} (fold : Core.Machine Output (Batch Value)) (state : Output)
    (slot : Option (Framed Value)) : Output :=
  match frameEntry slot with
  | some entry => applyEntry fold state entry
  | none => state

private theorem fold_slots {Value Output : Type} (fold : Core.Machine Output (Batch Value))
    (history : List (Option (Framed Value))) :
    history.foldl (applySlot fold) fold.init = Core.fold fold (history.filterMap frameEntry) := by
  rw [Core.fold, List.foldl_filterMap]
  congr 1
  funext state slot
  cases projected : frameEntry slot <;> simp [applySlot, projected]

/-- An image certified at the page's starting cut installs the same state as replay from genesis. -/
theorem install_from_retained_page {Value Output : Type} {view : Log.View (Option (Framed Value))}
    (page : Log.Page view) (fold : Core.Machine Output (Batch Value)) (image : Output)
    (certified : image = Core.fold fold ((view.history.take page.after).filterMap frameEntry)) :
    ∃ cut : Recovery.Install.VerifiedCut (applySlot fold) fold.init,
      cut.source = view.history ∧ cut.through = page.after ∧ cut.target = page.through ∧
      cut.suffix = page.records ∧
      Recovery.Install.install cut = Core.fold fold ((view.history.take page.through).filterMap frameEntry) := by
  let cut : Recovery.Install.VerifiedCut (applySlot fold) fold.init := {
    source := view.history
    through := page.after
    target := page.through
    readableBase := image
    suffix := page.records
    ordered := page.ordered
    withinSource := page.available
    certifiedBase := certified.trans (fold_slots fold _).symm
    exactSuffix := by simp only [Log.Page.records, List.take_drop, Nat.add_sub_of_le page.ordered]
  }
  exact ⟨cut, rfl, rfl, rfl, rfl, (Recovery.Install.install_exact cut).trans (fold_slots fold _)⟩

end Recovery

private def groupsAt {Value Group : Type} (groups : Core.Batch Value → List Group) :
    Database.Slot Value → Option (List Group)
  | none => none
  | some frame => match frame.stored.entry with
    | .batch batch => some (groups batch)
    | _ => none

/-- A changes response projects a retained journal page at one cut with the same erasure basis. -/
theorem changes_from_port {Value Group : Type} {view : Log.View (Database.Slot Value)}
    (page : Log.Page view) (historyFloor : Nat) (active : historyFloor ≤ page.after)
    (groups : Core.Batch Value → List Group) (admit : Read.Changes.Basis → Group → Read.Changes.GroupAdmission) :
    let basis : Read.Changes.Basis := ⟨page.through, view.head⟩
    Read.Changes.changes ((view.history.drop view.floor).map (groupsAt groups))
      view.floor historyFloor page.after page.through view.head admit =
      (Read.Changes.projectBatches basis admit ((page.records.map (groupsAt groups)).zipIdx (page.after + 1))).map
        (fun batches => (basis, batches)) := by
  have complete : ((view.history.drop view.floor).map (groupsAt groups)).length = view.head - view.floor := by
    simp [Log.View.head]
  rw [Read.Changes.changes_exact _ admit (Nat.max_le.mpr ⟨page.retained, active⟩) page.ordered page.available complete]
  simp [Read.Changes.segment, Log.Page.records, ← List.map_drop, ← List.map_take,
    List.drop_drop, Nat.add_sub_of_le page.retained]

theorem changes_refuse_expired_cursor {Value Group : Type} (view : Log.View (Database.Slot Value))
    (historyFloor after through : Nat) (groups : Core.Batch Value → List Group)
    (admit : Read.Changes.Basis → Group → Read.Changes.GroupAdmission)
    (expired : after < max view.floor historyFloor) :
    Read.Changes.changes ((view.history.drop view.floor).map (groupsAt groups))
      view.floor historyFloor after through view.head admit = .error .cursorExpired :=
  Read.Changes.cursor_expired_definite _ admit expired

end RTDB.System.Execution
