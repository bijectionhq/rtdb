import RTDB.Recovery.CoverLedger
import RTDB.Reclaim.Safety
import RTDB.System.Execution

set_option autoImplicit false

namespace RTDB.System.Execution

open Compose

private theorem published_object_changes_only_on_deletion {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend} (step : Next before action after)
    {key : ObjectKey} {bytes : ByteArray} (written : before.store.objects key = some bytes)
    (noDelete : ∀ node, action ≠ .object node (.delete key)) : after.store.objects key = some bytes := by
  cases step with
  | @object node boot replicas storeAction store running accepted =>
    cases accepted with
    | read _ => exact written
    | @create target _ _ _ _ _ absent =>
      by_cases same : key = target
      · subst target
        rw [written] at absent
        contradiction
      · simpa only [update_elsewhere _ same] using written
    | «exists» _ _ => exact written
    | @delete target _ _ _ =>
      by_cases same : key = target
      · subst target
        exact False.elim (noDelete node rfl)
      · simpa only [update_elsewhere _ same] using written
  | _ => exact written

/-- An object that stays reachable keeps the bytes present when the interval began. -/
theorem reachable_object_keeps_bytes {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {key : ObjectKey} {bytes : ByteArray} {start finish : Nat} (ordered : start ≤ finish)
    (initial : LedgerReady ((run.state 0).store.ledgers key.incarnation))
    (published : (run.state start).store.objects key = some bytes)
    (kept : ∀ time, start ≤ time → time < finish →
      ∃ ledger, (run.state time).store.ledgers key.incarnation = some ledger ∧ ledger.image.reach (.obj key)) :
    (run.state finish).store.objects key = some bytes := by
  have stable : ∀ time, start ≤ time → time ≤ finish → (run.state time).store.objects key = some bytes := by
    intro time fromStart
    induction fromStart with
    | refl => intro _; exact published
    | @step time earlier ih =>
      intro within
      have prior : time < finish := by omega
      obtain ⟨ledger, current, reached⟩ := kept time earlier prior
      exact published_object_changes_only_on_deletion (run.next time) (ih (Nat.le_of_lt prior))
        (fun _ => reachable_object_is_not_deleted run initial current reached)
  exact stable finish ordered (Nat.le_refl _)

private theorem object_read_observes_store {Value : Type} {backend : Backend Value}
    {before after : State backend} {node : NodeId} {key : ObjectKey} {returned : Option ByteArray}
    (step : Next before (.object node (.read key returned)) after) :
    returned = before.store.objects key := by
  cases step with
  | object _ observed => exact (Store.Next.read_exact observed).1

/-- A read at the end of the protected interval returns the bytes initially published. -/
theorem reachable_object_reads_exact {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {key : ObjectKey} {bytes : ByteArray} {start finish node : Nat} {returned : Option ByteArray}
    (ordered : start ≤ finish) (initial : LedgerReady ((run.state 0).store.ledgers key.incarnation))
    (published : (run.state start).store.objects key = some bytes)
    (kept : ∀ time, start ≤ time → time < finish →
      ∃ ledger, (run.state time).store.ledgers key.incarnation = some ledger ∧ ledger.image.reach (.obj key))
    (read : run.action finish = .object node (.read key returned)) :
    returned = some bytes := by
  have step := run.next finish
  rw [read] at step
  exact (object_read_observes_store step).trans (reachable_object_keeps_bytes run ordered initial published kept)

private def HasGrant (ledger : Option Ledger) (key : ObjectKey) : Prop :=
  ∃ current, ledger = some current ∧ current.image.granted (.obj key)

private theorem ledger_update_preserves_grant {before after : Option Ledger} {action : Ledger.Action}
    (step : Ledger.Next before action after) {key : ObjectKey} (previous : HasGrant before key) :
    HasGrant after key := by
  cases step with
  | update success =>
    obtain ⟨previous, same, granted⟩ := previous
    cases same
    exact ⟨_, rfl, Reclaim.granted_monotone ⟨_, _, success⟩ _ granted⟩
  | lostCAS _ | refused _ => exact previous

private theorem published_grant_persists {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend}
    (step : Next before action after) {key : ObjectKey}
    (previous : HasGrant (before.store.ledgers key.incarnation) key) :
    HasGrant (after.store.ledgers key.incarnation) key := by
  cases step with
  | @ledger db node boot replicas updateAction ledger running allowed advanced =>
    by_cases same : key.incarnation = db
    · rw [same] at previous ⊢
      simpa only [Store.updateLedger, update_at] using ledger_update_preserves_grant advanced previous
    · simpa only [Store.updateLedger, update_elsewhere _ same] using previous
  | object _ accepted => simpa only [accepted.ledgers_unchanged] using previous
  | _ => exact previous

private theorem written_object_present_or_granted {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) {key : ObjectKey} {start later : Nat} (ordered : start ≤ later)
    {bytes : ByteArray} (written : (run.state start).store.objects key = some bytes) :
    (run.state later).store.objects key = some bytes ∨ HasGrant ((run.state later).store.ledgers key.incarnation) key := by
  classical
  induction ordered with
  | refl => exact Or.inl written
  | @step time earlier ih =>
    have step := run.next time
    rcases ih with bytesAt | previous
    · by_cases deleted : ∃ node, run.action time = .object node (.delete key)
      · obtain ⟨node, action⟩ := deleted
        rw [action] at step
        exact Or.inr (published_grant_persists step (object_deletion_requires_grant step))
      · exact Or.inl (published_object_changes_only_on_deletion step bytesAt (fun node deletedAt =>
          deleted ⟨node, deletedAt⟩))
    · exact Or.inr (published_grant_persists step previous)

private theorem created_object_present {Value : Type} {backend : Backend Value}
    {before after : State backend} {node : NodeId} {key : ObjectKey} {bytes : ByteArray}
    (step : Next before (.object node (.put key bytes true)) after) :
    after.store.objects key = some bytes := by
  cases step with
  | object _ accepted =>
    cases accepted
    exact update_at _ _ _

/-- Reachability at the read suffices. Any intervening deletion would
have left a permanent grant incompatible with this very ledger revision. -/
theorem created_read_exact {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) {key : ObjectKey} {bytes : ByteArray}
    {start finish writer node : Nat} {returned : Option ByteArray} {ledger : Ledger}
    (ordered : start < finish)
    (initial : LedgerReady ((run.state 0).store.ledgers key.incarnation))
    (put : run.action start = .object writer (.put key bytes true))
    (current : (run.state finish).store.ledgers key.incarnation = some ledger)
    (reached : ledger.image.reach (.obj key))
    (read : run.action finish = .object node (.read key returned)) :
    (run.state finish).store.objects key = some bytes ∧ returned = some bytes := by
  have create := run.next start
  rw [put] at create
  have written := created_object_present create
  rcases written_object_present_or_granted run (Nat.succ_le_of_lt ordered) written with
    stored | ⟨granting, recorded, granted⟩
  · have step := run.next finish
    rw [read] at step
    exact ⟨stored, (object_read_observes_store step).trans stored⟩
  · rw [current] at recorded
    cases recorded
    exact False.elim ((ledger_stays_ready run key.incarnation initial finish ledger current).1.1
      _ reached (Or.inl granted))

/-- The native provider premise follows from the actual composed object and ledger transitions. -/
def storePhysicalAt {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (time : Nat) {ledger : Ledger}
    (current : (run.state time).store.ledgers db = some ledger) : Reclaim.Physical ledger.image where
  present := fun name => ∃ key bytes, name = .obj key ∧ (run.state time).store.objects key = some bytes
  put := fun name => ∃ key, name = .obj key ∧ key.incarnation = db ∧
    ∃ earlier ≤ time, ∃ bytes, (run.state earlier).store.objects key = some bytes
  delete := by
    intro name written absent
    obtain ⟨key, rfl, same, earlier, ordered, bytes, original⟩ := written
    rcases written_object_present_or_granted run ordered original with still | ⟨permitted, stored, granted⟩
    · exact False.elim (absent ⟨key, bytes, rfl, still⟩)
    · rw [same, current] at stored
      cases stored
      exact granted

/-- At one matched journal and ledger cut, a native recovery root supplies its image bytes and retained page. -/
theorem recovery_cover_from_execution {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (time : Nat) {ledger : Ledger}
    (initial : LedgerReady ((run.state 0).store.ledgers db))
    (current : (run.state time).store.ledgers db = some ledger)
    (roots : List (Recovery.Cover.AnnouncedBase ObjectKey Core.KeyName))
    (announced : ledger.image.floor = 0 ∨
      ∃ base ∈ roots, base.edges.through < base.position ∧ base.position ≤ ledger.image.head)
    (rooted : ∀ base ∈ roots, ∃ id root,
      Recovery.Cover.LedgerProtects ledger.image (storePhysicalAt run db time current) base id root) :
    let view := ((run.state time).database db).journal.view
    ledger.image.floor = view.floor → ledger.image.head = view.head →
    view.floor = 0 ∨ ∃ base ∈ roots, ∃ (page : Log.Page view) (bytes : ByteArray),
      page.after = base.edges.through ∧ page.through = view.head ∧
      (run.state time).store.objects base.edges.imageRoot = some bytes ∧
      ∀ key ∈ base.edges.keys, ¬ ledger.image.closed (.key key) := by
  intro view floor head
  have valid := (ledger_stays_ready run db initial time ledger current).1
  have atFirstSlot : ledger.image.floor + 1 = 1 ∨
      ∃ base ∈ roots, base.edges.through < base.position ∧ base.position ≤ ledger.image.head := by
    exact announced.imp (congrArg (· + 1)) id
  rcases Recovery.Cover.always_recoverable_from_ledger ledger.image
      (storePhysicalAt run db time current) valid roots atFirstSlot rooted with untrimmed | recovered
  · exact Or.inl (floor.symm.trans (Nat.succ.inj untrimmed))
  · obtain ⟨base, member, retained, present, _, keys⟩ := recovered
    rw [floor, head] at retained
    obtain ⟨key, bytes, same, stored⟩ := present
    cases same
    let page := recoveryPage retained
    exact Or.inr ⟨base, member, page, bytes, rfl, rfl, stored, keys⟩

/-- A retained publication may appear after the read target.
Its image cut still determines the first replayed record. The scan reports
the publication as future and never includes it in that historical page.
Only the selected root needs custody. -/
theorem opening_recovery_from_execution {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (time : Nat) {ledger : Ledger}
    (initial : LedgerReady ((run.state 0).store.ledgers db))
    (current : (run.state time).store.ledgers db = some ledger)
    {roots : List (Recovery.Cover.AnnouncedBase ObjectKey Core.KeyName)}
    {base : Recovery.Cover.AnnouncedBase ObjectKey Core.KeyName}
    (frames : ∀ b ∈ roots, b.edges.through < b.position)
    {target : Nat} (available : target ≤ ledger.image.head)
    (choice : Recovery.Cover.selected roots target = some base)
    (published : base.position ≤ ledger.image.head)
    {id : Reclaim.RootId} {root : Reclaim.Root}
    (held : Recovery.Cover.LedgerProtects ledger.image (storePhysicalAt run db time current) base id root) :
    let view := ((run.state time).database db).journal.view
    ledger.image.floor = view.floor → ledger.image.head = view.head →
    Recovery.Cover.admitsCheckpoint view.floor base.edges.through = true ∧
      (Recovery.Cover.Opening.scan view.floor target roots).answer =
        .image (if target < base.position then base.edges.through else base.position)
          (decide (target < base.position)) base.edges
          (Recovery.Cover.Opening.exactBasis view.floor target roots) ∧
      ∃ (page : Log.Page view) (bytes : ByteArray),
        page.after = base.edges.through ∧ page.through = target ∧
        (run.state time).store.objects base.edges.imageRoot = some bytes ∧
        ∀ key ∈ base.edges.keys, ¬ ledger.image.closed (.key key) := by
  intro view floor head
  obtain ⟨member, eligible⟩ := List.mem_filter.mp (List.mem_of_getLast? choice)
  have valid := (ledger_stays_ready run db initial time ledger current).1
  have admitted := held.admitted valid (Nat.lt_of_lt_of_le (frames base member) published)
  rw [floor] at admitted
  rw [head] at available
  let page : Log.Page view := ⟨base.edges.through, target, of_decide_eq_true admitted,
    of_decide_eq_true eligible, available⟩
  have reachable : ledger.image.reach (.obj base.edges.imageRoot) :=
    .seed (Or.inr (Or.inr ⟨id, root, held.live, Or.inl held.image⟩))
  obtain ⟨key, bytes, same, stored⟩ := Reclaim.live_roots_present valid
    (storePhysicalAt run db time current) reachable held.written
  cases same
  refine ⟨admitted, ?_, page, bytes, rfl, rfl, stored, fun k required =>
    Erase.Reclamation.recovery_root_keeps_its_keys valid held.live (held.keys k required)⟩
  simp [Recovery.Cover.Opening.scan_correct, Recovery.Cover.Opening.answer, choice, admitted]

/-- At the head the selected publication has been applied. -/
theorem selected_recovery_from_execution {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (time : Nat) {ledger : Ledger}
    (initial : LedgerReady ((run.state 0).store.ledgers db))
    (current : (run.state time).store.ledgers db = some ledger)
    {roots : List (Recovery.Cover.AnnouncedBase ObjectKey Core.KeyName)}
    {base : Recovery.Cover.AnnouncedBase ObjectKey Core.KeyName}
    (frames : ∀ b ∈ roots, b.edges.through < b.position)
    (choice : Recovery.Cover.selected roots ledger.image.head = some base)
    (applied : base.position ≤ ledger.image.head)
    {id : Reclaim.RootId} {root : Reclaim.Root}
    (held : Recovery.Cover.LedgerProtects ledger.image (storePhysicalAt run db time current) base id root) :
    let view := ((run.state time).database db).journal.view
    ledger.image.floor = view.floor → ledger.image.head = view.head →
    Recovery.Cover.admitsCheckpoint view.floor base.edges.through = true ∧
      ∃ (page : Log.Page view) (bytes : ByteArray),
        page.after = base.edges.through ∧ page.through = view.head ∧
        (run.state time).store.objects base.edges.imageRoot = some bytes ∧
        ∀ key ∈ base.edges.keys, ¬ ledger.image.closed (.key key) := by
  intro view floor head
  obtain ⟨admitted, _, page, bytes, after, through, stored, keys⟩ :=
    opening_recovery_from_execution run db time initial current frames (Nat.le_refl _)
      choice applied held floor head
  exact ⟨admitted, page, bytes, after, through.trans head, stored, keys⟩

/-- A live collector can grant, delete and settle an unreachable object through the deployment. -/
theorem collection_path_enabled {Value : Type} {backend : Backend Value} {before : State backend}
    {key : ObjectKey} {node boot epoch cover : Nat} {flight : List Nat} {replicas : DatabaseId → Database.Replica}
    {ledger : Ledger} (running : before.nodes node = .running boot replicas)
    (writable : (replicas key.incarnation).writer.phase = .writable epoch cover flight)
    (stored : before.store.ledgers key.incarnation = some ledger)
    (installed : Reclaim.Installed ledger.image epoch) (valid : ledger.image.inv)
    (eligible : ledger.image.grantable (.obj key)) :
    ∃ granted removed final,
      Next before (.ledger key.incarnation node (.update ledger.version (some epoch) (.grant [.obj key]))) granted ∧
      Next granted (.object node (.delete key)) removed ∧
      Next removed (.ledger key.incarnation node (.update (ledger.version + 1) none (.settle (.obj key)))) final ∧
      final.store.objects key = none ∧
      ∃ settled, final.store.ledgers key.incarnation = some settled ∧ settled.image.dead (.obj key) := by
  obtain ⟨grantImage, applied, granted⟩ := Reclaim.grant_enabled installed valid eligible
  let grantCAS : Ledger.Next (before.store.ledgers key.incarnation)
      (.update ledger.version (some epoch) (.grant [.obj key])) (some ⟨ledger.version + 1, grantImage⟩) :=
    stored.symm ▸ Ledger.Next.update applied
  let grantedState : State backend := { before with store := before.store.updateLedger key.incarnation grantCAS }
  have grantAllowed : Database.ledgerAllows (replicas key.incarnation).writer
      (.update ledger.version (some epoch) (.grant [.obj key])) := fun _ => ⟨epoch, cover, flight, writable, rfl⟩
  have grantStep : Next before
      (.ledger key.incarnation node (.update ledger.version (some epoch) (.grant [.obj key])))
      grantedState := .ledger running grantAllowed grantCAS
  have finalGrant : grantedState.store.ledgers key.incarnation = some ⟨ledger.version + 1, grantImage⟩ := by
    exact update_at before.store.ledgers key.incarnation _
  let removedStore : Store := { grantedState.store with objects := update grantedState.store.objects key none }
  let removed : State backend := { grantedState with store := removedStore }
  have removeStep : Next grantedState (.object node (.delete key)) removed := .object running (.delete finalGrant granted)
  obtain ⟨finalImage, settled, dead⟩ := Reclaim.settle_enabled (Reclaim.apply_sound applied).1 granted
  let settleCAS : Ledger.Next (removed.store.ledgers key.incarnation)
      (.update (ledger.version + 1) none (.settle (.obj key))) (some ⟨ledger.version + 1 + 1, finalImage⟩) :=
    finalGrant.symm ▸ Ledger.Next.update settled
  let final : State backend := { removed with store := removed.store.updateLedger key.incarnation settleCAS }
  have settleAllowed : Database.ledgerAllows (replicas key.incarnation).writer
      (.update (ledger.version + 1) none (.settle (.obj key))) := by simp [Database.ledgerAllows, Reclaim.Op.writerOnly]
  exact ⟨grantedState, removed, final, grantStep, removeStep, Next.ledger (s := removed) running settleAllowed settleCAS,
    update_at grantedState.store.objects key none, ⟨_, update_at removed.store.ledgers key.incarnation _, dead⟩⟩

private theorem granted_absence_persists {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend} (step : Next before action after)
    {key : ObjectKey} (absent : before.store.objects key = none)
    (grant : HasGrant (before.store.ledgers key.incarnation) key) :
    after.store.objects key = none := by
  cases step with
  | @object _ _ _ _ _ _ accepted =>
    cases accepted with
    | read _ | «exists» _ _ => exact absent
    | @create target ledger bytes matching _ notGranted _ =>
      by_cases same : key = target
      · subst target
        obtain ⟨authorized, recorded, held⟩ := grant
        rw [matching] at recorded
        cases recorded
        exact False.elim (notGranted held)
      · simpa only [update_elsewhere _ same] using absent
    | @delete target _ _ _ =>
      by_cases same : key = target
      · subst target
        exact update_at _ _ _
      · simpa only [update_elsewhere _ same] using absent
  | _ => exact absent

private theorem next_deletion_removes_exact_object {Value : Type} {backend : Backend Value}
    {before after : State backend} {node : NodeId} {key : ObjectKey}
    (step : Next before (.object node (.delete key)) after) :
    after.store.objects key = none := by
  cases step with
  | object _ accepted =>
    cases accepted
    exact update_at _ _ _

/-- A provider deletion cannot be undone by a new put at the same object identity. -/
theorem deleted_object_cannot_reappear {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) {key : ObjectKey} {start later node : Nat}
    (deleted : run.action start = .object node (.delete key)) (afterDelete : start < later) :
    (run.state later).store.objects key = none := by
  have removed := run.next start
  rw [deleted] at removed
  have holds : ∀ time, start + 1 ≤ time →
      (run.state time).store.objects key = none ∧ HasGrant ((run.state time).store.ledgers key.incarnation) key := by
    intro time ordered
    induction ordered with
    | refl => exact ⟨next_deletion_removes_exact_object removed,
        published_grant_persists removed (object_deletion_requires_grant removed)⟩
    | @step time earlier ih =>
      exact ⟨granted_absence_persists (run.next time) ih.1 ih.2, published_grant_persists (run.next time) ih.2⟩
  exact (holds later (Nat.succ_le_of_lt afterDelete)).1

end RTDB.System.Execution
