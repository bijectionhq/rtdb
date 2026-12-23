import RTDB.Recovery.Cover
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
    case checkpoint through =>
      subst event
      exact Nat.max_le.mpr ⟨previous, allowed.2.2.2⟩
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

theorem object_deletion_requires_grant {Value : Type} {backend : Backend Value}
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
    ∃ cut : Recovery.Install.VerifiedCut (_root_.Logkeeper.Recovery.Resumable.plain fold.init (applySlot fold)),
      cut.source = view.history ∧ cut.through = page.after ∧ cut.target = page.through ∧
      cut.suffix = page.records ∧
      Recovery.Install.install cut = Core.fold fold ((view.history.take page.through).filterMap frameEntry) := by
  let cut : Recovery.Install.VerifiedCut (_root_.Logkeeper.Recovery.Resumable.plain fold.init (applySlot fold)) := {
    source := view.history
    through := page.after
    target := page.through
    readableBase := image
    suffix := page.records
    ordered := page.ordered
    withinSource := page.available
    certifiedBase := certified.trans (fold_slots fold (view.history.take page.after)).symm
    exactSuffix := by simp only [Log.Page.records, List.take_drop, Nat.add_sub_of_le page.ordered]
  }
  exact ⟨cut, rfl, rfl, rfl, rfl, (Recovery.Install.install_exact cut).trans (fold_slots fold _)⟩

/-- The native recovery cover names the first retained slot, while the port floor is the last removed one. -/
def recoveryPage {Value ImageRoot Key : Type} {view : Log.View (Option (Framed Value))}
    {base : Recovery.Cover.AnnouncedBase ImageRoot Key}
    (retained : Recovery.Cover.CoversRetained base (view.floor + 1) view.head) : Log.Page view where
  after := base.edges.through
  through := view.head
  retained := Nat.le_of_succ_le_succ retained.1
  ordered := Nat.le_trans (Nat.le_of_lt retained.2.1) retained.2.2.1
  available := Nat.le_refl _

/-- A retained Announce binds the authenticated image to the exact suffix through the port head. -/
theorem install_from_announced_cover {Value Output Encoded : Type} {view : Log.View (Option (Framed Value))}
    {base : Recovery.Cover.AnnouncedBase Digest KeyName}
    (retained : Recovery.Cover.CoversRetained base (view.floor + 1) view.head)
    {frame : Framed Value} {announced : Announce}
    (slot : view.history[base.position - 1]? = some (some frame))
    (commit : frame.stored.entry = .announce announced)
    (matched : announced.through = base.edges.through ∧
      announced.root = base.edges.imageRoot ∧ announced.keys = base.edges.keys)
    (fold : Core.Machine Output (Batch Value)) (codec : Recovery.Image.Codec Output Encoded Digest)
    (supported : Recovery.Image.supported codec.current announced.codec = true) (image : Encoded)
    (imageRoot : codec.root image = base.edges.imageRoot)
    (certifiedRoot : announced.root =
      codec.root (codec.checkpoint announced.codec
        (Core.fold fold ((view.history.take announced.through).filterMap frameEntry))))
    {hashed : Encoded → Prop}
    (bindsImage : ∀ a b, hashed a → hashed b → codec.root a = codec.root b → a = b)
    (imageHashed : hashed image)
    (certifiedHashed : hashed (codec.checkpoint announced.codec
      (Core.fold fold ((view.history.take announced.through).filterMap frameEntry)))) :
    ∃ cut : Recovery.Install.VerifiedCut (_root_.Logkeeper.Recovery.Resumable.plain fold.init (applySlot fold)),
      view.floor < base.position ∧
      (recoveryPage retained).records[base.position - announced.through - 1]? = some (some frame) ∧
      frame.stored.entry = .announce announced ∧ announced.keys = base.edges.keys ∧
      cut.through = announced.through ∧
      cut.target = view.head ∧ cut.suffix = (recoveryPage retained).records ∧
      codec.restore image = .ok cut.readableBase ∧
      Recovery.Install.install cut = Core.fold fold (view.history.filterMap frameEntry) := by
  obtain ⟨through, root, keys⟩ := matched
  let page := recoveryPage retained
  let initial := Core.fold fold ((view.history.take page.after).filterMap frameEntry)
  have cutMatches : announced.through = page.after := through
  have observed : codec.restore image = .ok initial := by
    dsimp only [initial]
    rw [← cutMatches]
    exact Recovery.Image.certified_restore codec announced.codec _ image supported
      (imageRoot.trans (root.symm.trans certifiedRoot)) bindsImage imageHashed certifiedHashed
  obtain ⟨cut, source, certifiedAt, target, suffix, installed⟩ :=
    install_from_retained_page page fold initial rfl
  have present : (recoveryPage retained).records[base.position - announced.through - 1]? = some (some frame) := by
    have order := retained.2.1
    have bounded := retained.2.2.1
    rw [through]
    change ((view.history.drop base.edges.through).take
      (view.head - base.edges.through))[base.position - base.edges.through - 1]? = some (some frame)
    rw [List.getElem?_take, ite_eq_left (by omega), List.getElem?_drop]
    rw [show base.edges.through + (base.position - base.edges.through - 1) = base.position - 1 by omega]
    exact slot
  have readable : cut.readableBase = initial := by
    rw [cut.base_exact, source, certifiedAt, fold_slots]
  refine ⟨cut, ?_, present, commit, keys, certifiedAt.trans cutMatches.symm, target, suffix, ?_, ?_⟩
  · have := retained.1
    have := retained.2.1
    omega
  · exact readable.symm ▸ observed
  · simpa only [page, recoveryPage, Log.View.head, List.take_length] using installed

theorem recovery_cover_keeps_first_publication :
    let digest : Digest := Vector.replicate 32 0
    let base : Recovery.Cover.AnnouncedBase Digest KeyName := ⟨1, ⟨digest, 0, 1, []⟩⟩
    let announced : Announce := ⟨0, digest, 0, [], digest, digest⟩
    let frame : Framed Unit := ⟨1, ⟨digest, none⟩, ⟨.announce announced, digest⟩⟩
    let view : Log.View (Option (Framed Unit)) := ⟨[some frame], 0, by decide⟩
    ∃ retained : Recovery.Cover.CoversRetained base (view.floor + 1) view.head,
      (recoveryPage retained).records = [some frame] := by
  exact ⟨⟨by decide, by decide, by decide, rfl⟩, rfl⟩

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
    (groups : Core.Batch Value → List Group) (classifyGroup : Read.Changes.Basis → Group → Read.Changes.GroupAdmission) :
    let basis : Read.Changes.Basis := ⟨page.through, view.head⟩
    Read.Changes.changes ((view.history.drop view.floor).map (groupsAt groups))
      view.floor historyFloor page.after page.through view.head classifyGroup =
      (Read.Changes.projectBatches basis classifyGroup ((page.records.map (groupsAt groups)).zipIdx (page.after + 1))).map
        (fun batches => (basis, batches)) := by
  have complete : ((view.history.drop view.floor).map (groupsAt groups)).length = view.head - view.floor := by
    simp [Log.View.head]
  rw [Read.Changes.changes_exact _ classifyGroup (Nat.max_le.mpr ⟨page.retained, active⟩) page.ordered page.available complete]
  simp [Read.Changes.segment, Log.Page.records, ← List.map_drop, ← List.map_take,
    List.drop_drop, Nat.add_sub_of_le page.retained]

theorem changes_refuse_expired_cursor {Value Group : Type} (view : Log.View (Database.Slot Value))
    (historyFloor after through : Nat) (groups : Core.Batch Value → List Group)
    (classifyGroup : Read.Changes.Basis → Group → Read.Changes.GroupAdmission)
    (expired : after < max view.floor historyFloor) :
    Read.Changes.changes ((view.history.drop view.floor).map (groupsAt groups))
      view.floor historyFloor after through view.head classifyGroup = .error .cursorExpired :=
  Read.Changes.cursor_expired_definite _ classifyGroup expired

section ChangesVisibility

open Read.Changes

def visibleSegment {Group : Type} (basis : Basis) (classifyGroup : Basis → Group → GroupAdmission) :
    List (Option (List Group) × Nat) → List (Option (List Group) × Nat) :=
  List.map fun (groups, position) => (some ((groups.getD []).filter fun group => (classifyGroup basis group).visible), position)

private theorem filter_visible_groups {Group : Type} (basis : Basis) (classifyGroup : Basis → Group → GroupAdmission)
    (position : Nat) (groups : List Group) :
    groups.filterM (fun group => groupVisible basis position (classifyGroup basis group)) =
      (groups.filter fun group => (classifyGroup basis group).visible).filterM
        (fun group => groupVisible basis position (classifyGroup basis group)) := by
  suffices same : ∀ acc,
      groups.filterAuxM (fun group => groupVisible basis position (classifyGroup basis group)) acc =
        (groups.filter fun group => (classifyGroup basis group).visible).filterAuxM
          (fun group => groupVisible basis position (classifyGroup basis group)) acc by
    rw [List.filterM, List.filterM, same []]
  induction groups with
  | nil => intro acc; rfl
  | cons group rest ih =>
    intro acc
    cases permitted : (classifyGroup basis group).visible
    · have skip : groupVisible basis position (classifyGroup basis group) = .ok false := by simp [groupVisible, permitted]
      simp only [List.filter_cons, permitted, Bool.false_eq_true, ite_false, List.filterAuxM, skip, Except.bind,
        bind, Bool.cond_false]
      exact ih acc
    · simp only [List.filter_cons, permitted, ite_true, List.filterAuxM, ih]


private theorem project_visible_segment {Group : Type} (basis : Basis) (classifyGroup : Basis → Group → GroupAdmission)
    (segment : List (Option (List Group) × Nat)) :
    projectBatches basis classifyGroup segment = projectBatches basis classifyGroup (visibleSegment basis classifyGroup segment) := by
  induction segment with
  | nil => rfl
  | cons slot rest ih =>
    obtain ⟨groups, position⟩ := slot
    cases groups <;>
      simp only [visibleSegment, List.map_cons, Option.getD_none, Option.getD_some, List.filter_nil,
        projectBatches, List.filterMapM_cons] at ih ⊢
    all_goals rw [← ih]
    · rfl
    · rename_i groups
      rw [← filter_visible_groups basis classifyGroup position groups]

theorem changes_projection_ignores_hidden_groups {Group : Type} (basis : Basis)
    (classifyGroup : Basis → Group → GroupAdmission) {left right : List (Option (List Group) × Nat)}
    (same : visibleSegment basis classifyGroup left = visibleSegment basis classifyGroup right) :
    projectBatches basis classifyGroup left = projectBatches basis classifyGroup right := by
  rw [project_visible_segment basis classifyGroup left, project_visible_segment basis classifyGroup right, same]

/-- At one retained interval and erasure basis, hidden journal groups do not change a Changes reply. -/
theorem changes_response_isolated {Value Group : Type}
    {left right : Log.View (Database.Slot Value)} (first : Log.Page left) (last : Log.Page right)
    (historyFloor : Nat) (activeFirst : historyFloor ≤ first.after) (activeLast : historyFloor ≤ last.after)
    (groups : Core.Batch Value → List Group) (classifyGroup : Read.Changes.Basis → Group → GroupAdmission)
    (after : first.after = last.after) (through : first.through = last.through) (seen : left.head = right.head)
    (visible :
      visibleSegment ⟨first.through, left.head⟩ classifyGroup ((first.records.map (groupsAt groups)).zipIdx (first.after + 1)) =
      visibleSegment ⟨first.through, left.head⟩ classifyGroup ((last.records.map (groupsAt groups)).zipIdx (first.after + 1))) :
    changes ((left.history.drop left.floor).map (groupsAt groups)) left.floor historyFloor first.after first.through
        left.head classifyGroup =
      changes ((right.history.drop right.floor).map (groupsAt groups)) right.floor historyFloor last.after last.through
        right.head classifyGroup := by
  rw [changes_from_port first historyFloor activeFirst groups classifyGroup,
    changes_from_port last historyFloor activeLast groups classifyGroup, ← through, ← seen, ← after]
  exact congrArg (Except.map fun batches => (Basis.mk first.through left.head, batches))
    (changes_projection_ignores_hidden_groups _ classifyGroup visible)

theorem hidden_withholding_matches_inert_slot :
    projectBatches ⟨1, 1⟩ (fun _ (_ : Nat) => ⟨false, true, some 1⟩) [(some [7], 1)] =
      projectBatches ⟨1, 1⟩ (fun _ (_ : Nat) => ⟨false, true, some 1⟩) [(none, 1)] :=
  changes_projection_ignores_hidden_groups _ _ rfl

end ChangesVisibility

end RTDB.System.Execution
