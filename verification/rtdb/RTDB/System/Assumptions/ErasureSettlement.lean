import RTDB.Erase.Receipts
import RTDB.Reclaim.Policy
import RTDB.System.Execution

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Compose

/-- The selected ledger's committed revision, with zero before any ledger is present. -/
def ledgerRevision {Value : Type} {backend : Backend Value} (state : State backend) (db : DatabaseId) : Nat :=
  ((state.store.ledgers db).map Ledger.version).getD 0

private theorem next_ledger_revision_mono {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend}
    (transition : Next before action after) (db : DatabaseId) :
    ledgerRevision before db ≤ ledgerRevision after db := by
  cases transition with
  | @ledger target node boot replicas updateAction ledger _ _ applied _ =>
    by_cases same : db = target
    · subst db
      simpa only [ledgerRevision, Store.updateLedger, update_at] using applied.version_mono
    · simp [ledgerRevision, Store.updateLedger, update_elsewhere _ same]
  | object running applied =>
    cases applied <;> exact Nat.le_refl _
  | _ => exact Nat.le_refl _

private theorem ledger_revision_mono {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) {first through : Nat} (ordered : first ≤ through) :
    ledgerRevision (run.state first) db ≤ ledgerRevision (run.state through) db := by
  induction ordered with
  | refl => exact Nat.le_refl _
  | @step through _ ih => exact Nat.le_trans ih (next_ledger_revision_mono (run.next through) db)

private def KeySettled (ledger : Option Ledger) (key : Core.KeyName) : Prop :=
  ledger.elim False fun snapshot => snapshot.image.dead (.key key)

private theorem advancing_key_settlement {before after : Option Ledger}
    {expected : Nat} {epoch : Option Nat} {key : Core.KeyName}
    (transition : Ledger.Next before (.update expected epoch (.settle (.key key))) after)
    (advanced : ((before.map Ledger.version).getD 0) < ((after.map Ledger.version).getD 0)) :
    ((before.map Ledger.version).getD 0) = expected ∧ ((after.map Ledger.version).getD 0) = expected + 1 ∧
      KeySettled after key := by
  cases transition with
  | update accepted => simp [KeySettled, (Reclaim.settle_exact accepted).2]
  | lostCAS _ | refused _ => exact False.elim (Nat.lt_irrefl _ advanced)

private theorem advancing_settlement_is_exact {Value : Type} {backend : Backend Value}
    {before after : State backend} {db : DatabaseId} {node expected : Nat}
    {epoch : Option Nat} {key : Core.KeyName}
    (transition : Next before (.ledger db node (.update expected epoch (.settle (.key key)))) after)
    (advanced : ledgerRevision before db < ledgerRevision after db) :
    ledgerRevision before db = expected ∧ ledgerRevision after db = expected + 1 ∧
      KeySettled (after.store.ledgers db) key := by
  cases transition with
  | ledger _ _ applied _ =>
    simp only [ledgerRevision, Store.updateLedger, update_at] at advanced ⊢
    exact advancing_key_settlement applied advanced

open Erase.Receipts

private theorem ledger_settlement_preserved {before after : Option Ledger} {action : Ledger.Action}
    (transition : Ledger.Next before action after) {key : Core.KeyName}
    (settled : KeySettled before key) : KeySettled after key := by
  cases transition with
  | @update before after epoch op applied =>
    have drafted := (Reclaim.apply_sound applied).2.2
    change before.image.dead (.key key) at settled
    change after.dead (.key key)
    cases op <;> simp only [Reclaim.draft] at drafted
    all_goals repeat' first | contradiction | split at drafted
    all_goals cases drafted <;> first | exact settled | exact Or.inl settled
  | lostCAS _ | refused _ => exact settled

private theorem key_settlement_preserved {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend}
    (transition : Next before action after) (db : DatabaseId) {key : Core.KeyName}
    (settled : KeySettled (before.store.ledgers db) key) : KeySettled (after.store.ledgers db) key := by
  cases transition with
  | @ledger target node boot replicas updateAction ledger _ _ applied _ =>
    by_cases same : db = target
    · subst db
      simpa only [Store.updateLedger, update_at] using ledger_settlement_preserved applied settled
    · simpa only [Store.updateLedger, update_elsewhere _ same] using settled
  | object _ applied =>
    rwa [applied.ledgers_unchanged]
  | _ => exact settled

private theorem key_settlement_persists {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) {key : Core.KeyName} {first last : Nat}
    (ordered : first ≤ last) (settled : KeySettled ((run.state first).store.ledgers db) key) :
    KeySettled ((run.state last).store.ledgers db) key := by
  induction ordered with
  | refl => exact settled
  | @step later _ ih => exact key_settlement_preserved (run.next later) db ih

private noncomputable def settlementObservationAt {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (ledgerName : String) (time : Nat) : Option Reclaim.Native.Observation :=
  open Classical in
  match run.action time with
  | .ledger target _ (.update expected epoch (.settle (.key key))) =>
    let before := run.state time
    let after := run.state (time + 1)
    if target = db ∧ ledgerRevision before db < ledgerRevision after db ∧
        ¬ KeySettled (before.store.ledgers db) key then
      let head := ((after.store.ledgers db).map (fun ledger => ledger.image.head)).getD 0
      some (.committed ledgerName ⟨time, expected, ledgerRevision after db, epoch, head, .settle ⟨.key key, none⟩⟩)
    else none
  | _ => none

/-- Project the committed revision where each key first becomes settled on the selected ledger. -/
noncomputable def settlementObservations {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (ledgerName : String) (start count : Nat) : List Reclaim.Native.Observation :=
  (List.range' start count).filterMap (settlementObservationAt run db ledgerName)

theorem unchanged_revision_contributes_no_settlement {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (time : Nat)
    (unchanged : ledgerRevision (run.state (time + 1)) db = ledgerRevision (run.state time) db) :
    settlementObservations run db ledgerName time 1 = [] := by
  have ignored : settlementObservationAt run db ledgerName time = none := by
    unfold settlementObservationAt
    split <;> simp [unchanged]
  simp [settlementObservations, ignored]

theorem fresh_key_settlement_reports_its_committed_revision {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (time : Nat)
    {snapshot : Ledger} {key : Core.KeyName} {node expected : Nat} {epoch : Option Nat}
    (issued : run.action time = .ledger db node (.update expected epoch (.settle (.key key))))
    (present : (run.state time).store.ledgers db = some snapshot)
    (unsettled : ¬ snapshot.image.dead (.key key))
    (advanced : ledgerRevision (run.state time) db < ledgerRevision (run.state (time + 1)) db) :
    (settlementObservations run db ledgerName time 1).filterMap (committedSettlement ledgerName key) =
      [ledgerRevision (run.state (time + 1)) db] := by
  simp [settlementObservations, settlementObservationAt, issued, present, unsettled, advanced,
    KeySettled, committedSettlement]

private theorem projected_settlement_revision {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    {db : DatabaseId} {ledgerName : String} {start count : Nat} {key : Core.KeyName} {revision : Nat}
    (recorded : revision ∈ (settlementObservations run db ledgerName start count).filterMap
      (committedSettlement ledgerName key)) :
    ∃ time, start ≤ time ∧ time < start + count ∧
      ∃ node expected epoch, run.action time = .ledger db node (.update expected epoch (.settle (.key key))) ∧
        ledgerRevision (run.state time) db = expected ∧
        ledgerRevision (run.state (time + 1)) db = revision ∧ revision = expected + 1 ∧
          ¬ KeySettled ((run.state time).store.ledgers db) key ∧
          KeySettled ((run.state (time + 1)).store.ledgers db) key := by
  obtain ⟨observation, present, settlement⟩ := List.mem_filterMap.mp recorded
  obtain ⟨time, within, reported⟩ := List.mem_filterMap.mp present
  obtain ⟨offset, bound, atTime⟩ := List.mem_range'.mp within
  simp only [Nat.one_mul] at atTime
  refine ⟨time, by omega, by omega, ?_⟩
  unfold settlementObservationAt at reported
  split at reported
  next target node expected epoch observedKey executed =>
    dsimp only at reported
    split at reported
    next happened =>
      obtain ⟨rfl, advanced, unsettled⟩ := happened
      cases reported
      simp only [committedSettlement, true_and, Reclaim.Native.Identity.mk.injEq, Core.Name.key.injEq,
        and_true] at settlement
      by_cases sameKey : observedKey = key
      · subst observedKey
        have step := run.next time
        rw [executed] at step
        obtain ⟨before, after, settled⟩ := advancing_settlement_is_exact step advanced
        have position : ledgerRevision (run.state (time + 1)) target = revision := by simpa using settlement
        exact ⟨node, expected, epoch, executed, before, position, position.symm.trans after, unsettled, settled⟩
      · simp [sameKey] at settlement
    next skipped => cases reported
  next _ => cases reported

/-- A receipt takes the actual advance of the exact key's ledger CAS, with a matching expected revision. -/
theorem first_receipt_revision_is_a_committed_settlement {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (through : Nat)
    {key : Core.KeyName} {revision : Nat}
    (recorded : firstSettlementRevision ledgerName (settlementObservations run db ledgerName 0 through) key =
      some revision) :
    ∃ time < through, ∃ node expected epoch,
      run.action time = .ledger db node (.update expected epoch (.settle (.key key))) ∧
      ledgerRevision (run.state time) db = expected ∧ ledgerRevision (run.state (time + 1)) db = revision ∧
      revision = expected + 1 := by
  obtain ⟨observation, present, committed⟩ := first_settlement_revision_recorded recorded
  obtain ⟨time, _, withinBound, node, expected, epoch, operation, before, after, advance, _, _⟩ :=
    projected_settlement_revision run (List.mem_filterMap.mpr ⟨_, present, committed⟩)
  exact ⟨time, by simpa using withinBound, node, expected, epoch, operation, before, after, advance⟩

theorem first_receipt_revision_matches_a_fresh_key_settlement {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (through time : Nat)
    {snapshot : Ledger} {key : Core.KeyName} {node expected : Nat} {epoch : Option Nat}
    (inside : time < through)
    (issued : run.action time = .ledger db node (.update expected epoch (.settle (.key key))))
    (present : (run.state time).store.ledgers db = some snapshot)
    (unsettled : ¬ snapshot.image.dead (.key key))
    (advanced : ledgerRevision (run.state time) db < ledgerRevision (run.state (time + 1)) db) :
    firstSettlementRevision ledgerName (settlementObservations run db ledgerName 0 through) key =
      some (ledgerRevision (run.state (time + 1)) db) := by
  have atTime := fresh_key_settlement_reports_its_committed_revision run db ledgerName time
    issued present unsettled advanced
  have included : ledgerRevision (run.state (time + 1)) db ∈
      (settlementObservations run db ledgerName time 1).filterMap (committedSettlement ledgerName key) := by
    rw [atTime]
    exact List.mem_cons_self
  obtain ⟨observation, observed, recorded⟩ := List.mem_filterMap.mp included
  obtain ⟨step, atStep, emitted⟩ := List.mem_filterMap.mp observed
  have same : step = time := by simpa using atStep
  subst step
  unfold firstSettlementRevision
  rw [List.min?_eq_some_iff]
  refine ⟨List.mem_filterMap.mpr ⟨observation, ?_, recorded⟩, ?_⟩
  · apply List.mem_filterMap.mpr
    exact ⟨time, List.mem_range'.mpr ⟨time, inside, by simp⟩, emitted⟩
  · intro revision candidate
    obtain ⟨other, _, _, _, _, _, _, _, committed, _, _, settled⟩ :=
      projected_settlement_revision run candidate
    have noEarlier : time ≤ other := by
      apply Nat.le_of_not_gt
      intro earlier
      have settledBefore := key_settlement_persists run db (show other + 1 ≤ time by omega) settled
      have dead : snapshot.image.dead (.key key) := by
        simpa [KeySettled, present] using settledBefore
      exact unsettled dead
    rw [← committed]
    exact ledger_revision_mono run db (by omega)

theorem legacy_settled_key_has_no_new_receipt_revision {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (through : Nat)
    {snapshot : Ledger} {key : Core.KeyName}
    (imported : (run.state 0).store.ledgers db = some snapshot)
    (settled : snapshot.image.dead (.key key)) :
    firstSettlementRevision ledgerName (settlementObservations run db ledgerName 0 through) key = none := by
  have initiallySettled : KeySettled ((run.state 0).store.ledgers db) key := by
    simpa [imported, KeySettled] using settled
  cases receipt : firstSettlementRevision ledgerName (settlementObservations run db ledgerName 0 through) key with
  | none => rfl
  | some revision =>
    obtain ⟨observation, present, committed⟩ := first_settlement_revision_recorded receipt
    obtain ⟨time, _, _, _, _, _, _, _, _, _, fresh, _⟩ :=
      projected_settlement_revision run (List.mem_filterMap.mpr ⟨observation, present, committed⟩)
    exact False.elim (fresh (key_settlement_persists run db (Nat.zero_le time) initiallySettled))

/-- A key with a recorded settlement is unreachable in every later valid ledger of its database. -/
theorem receipt_key_is_unreachable {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (through : Nat)
    {key : Core.KeyName} {revision time : Nat} {ledger : Ledger}
    (initial : Execution.LedgerReady ((run.state 0).store.ledgers db))
    (recorded : firstSettlementRevision ledgerName (settlementObservations run db ledgerName 0 through) key =
      some revision) (afterReceipt : through ≤ time) (current : (run.state time).store.ledgers db = some ledger) :
    ¬ ledger.image.reach (.key key) := by
  obtain ⟨observation, present, committed⟩ := first_settlement_revision_recorded recorded
  obtain ⟨step, _, beforeReceipt, _, _, _, _, _, _, _, _, settled⟩ :=
    projected_settlement_revision run (List.mem_filterMap.mpr ⟨observation, present, committed⟩)
  have dead := key_settlement_persists run db (show step + 1 ≤ time by omega) settled
  rw [current] at dead
  intro reached
  exact (Execution.ledger_stays_ready run db initial time ledger current).1.1 _ reached (.inr dead)

/-- A live held cut that still depends on a key excludes a settlement receipt for that key. -/
theorem held_catalog_key_has_no_receipt_revision {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (cut : Core.Cut) (ledgerName : String) (through : Nat)
    {key : Core.KeyName} {time : Nat} {ledger : Ledger} {id : Reclaim.RootId} {root : Reclaim.Root}
    (initial : Execution.LedgerReady ((run.state 0).store.ledgers cut.incarnation))
    (current : (run.state time).store.ledgers cut.incarnation = some ledger) (afterReceipt : through ≤ time)
    (live : ledger.image.live id root) (covered : ledger.image.expand root.target (ledger.image.cutName cut.through))
    (dependsOnKey : Reclaim.ReaderRetention.cutUses ledger.image (.key key) cut.through) :
    firstSettlementRevision ledgerName
      (settlementObservations run cut.incarnation ledgerName 0 through) key = none := by
  cases receipt : firstSettlementRevision ledgerName
      (settlementObservations run cut.incarnation ledgerName 0 through) key with
  | none => rfl
  | some revision =>
    have reached := Reclaim.ReaderRetention.cut_uses_is_reached live covered dependsOnKey
    exact False.elim
      (receipt_key_is_unreachable run cut.incarnation ledgerName through initial receipt afterReceipt current reached)

def terminalMarkerOfNative (identity : Reclaim.Native.TerminalIdentity) (deadline : Int) : TerminalMarker :=
  ⟨identity.incarnation, identity.finalPosition, identity.lastRecordDigest, identity.terminalDigest, deadline⟩

private theorem guard_then_ok {A : Type} (condition : Bool) (message : String) (next : Except String A)
    (after : A) : (do Reclaim.Native.guard condition message; next) = .ok after ↔
      condition = true ∧ next = .ok after := by
  cases condition <;> simp [Reclaim.Native.guard, Bind.bind, Except.bind, Pure.pure, Except.pure]

/-- Committed native disposal uses the marker and deadline acknowledged in the exact predecessor revision. -/
theorem native_disposal_confirms_exact_marker {before after : Reclaim.Native.Ledger} {cas : Reclaim.Native.CAS}
    {application : Reclaim.Native.TerminalApplication} (disposed : cas.edit = .dispose application)
    (committed : before.commit cas = .ok after) :
    ∃ arm, before.terminal = .active (some arm) ∧ arm.acknowledged = true ∧
      terminalMarkerOfNative arm.identity arm.deadline = terminalMarkerOfNative application.identity application.deadline ∧
      application.identity.finalPosition = before.head ∧ application.deadline ≤ application.appliedAt ∧
      application.armReadbackRevision = before.revision ∧ after.terminal = .disposed application := by
  cases terminal : before.terminal with
  | disposed previous =>
    simp [Reclaim.Native.Ledger.commit, disposed, terminal, guard_then_ok] at committed
    have impossible := committed.2.2
    cases impossible
  | active prior =>
    cases prior with
    | none =>
      simp [Reclaim.Native.Ledger.commit, disposed, terminal, guard_then_ok] at committed
    | some arm =>
      simp [Reclaim.Native.Ledger.commit, disposed, terminal, guard_then_ok] at committed
      by_cases due : application.deadline ≤ application.appliedAt
      · simp [Reclaim.Native.guard, due, Functor.map, Except.map, Pure.pure, Except.pure] at committed
        obtain ⟨⟨revision, _⟩, _, _, atHead, readback, validArm, ⟨sameIdentity, sameDeadline⟩, step⟩ := committed
        subst after
        exact ⟨arm, rfl, validArm, by rw [sameIdentity, sameDeadline], atHead, due, readback.trans revision, rfl⟩
      · simp [Reclaim.Native.guard, due, Functor.map, Except.map] at committed

/-- A completed terminal disposal names the actual key settlements on the marker's incarnation. -/
theorem terminal_disposal_completion_uses_committed_revisions {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (ledgerName : String) (through : Nat) (arm : TerminalMarker)
    {committed : Option TerminalMarker} {now : Int} {destroyed : List Core.KeyName}
    {settled : Core.KeyName → Bool} {revisions : List Nat}
    (completed : disposalCompletion ledgerName (settlementObservations run arm.incarnation ledgerName 0 through)
      committed (some arm) now destroyed settled = some revisions) :
    committed = some arm ∧ arm.deadline ≤ now ∧
      ∀ key ∈ destroyed, settled key = true ∧ ∃ revision ∈ revisions, ∃ time < through,
        ∃ node expected epoch,
          run.action time = .ledger arm.incarnation node (.update expected epoch (.settle (.key key))) ∧
          ledgerRevision (run.state time) arm.incarnation = expected ∧
          ledgerRevision (run.state (time + 1)) arm.incarnation = revision ∧ revision = expected + 1 := by
  obtain ⟨marker, matched, stored, due, keys, reported⟩ := disposal_completion_reopens_same_terminal completed
  cases matched
  refine ⟨stored, due, ?_⟩
  intro key member
  obtain ⟨isSettled, revision, recorded⟩ := keys key member
  refine ⟨isSettled, revision, ?_, first_receipt_revision_is_a_committed_settlement run arm.incarnation
    ledgerName through recorded⟩
  rw [reported]
  exact List.mem_filterMap.mpr ⟨key, member, recorded⟩

theorem terminal_disposal_refuses_a_key_without_a_ledger_commit {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (ledgerName : String) (arm : TerminalMarker) (key : Core.KeyName) :
    disposalCompletion ledgerName (settlementObservations run arm.incarnation ledgerName 0 0)
      (some arm) (some arm) arm.deadline [key] (fun _ => true) = none := by
  simp [disposalCompletion, settlementObservations, firstSettlementRevision]

/-- Later ledger activity leaves the receipt's first durable key settlement revisions fixed. -/
theorem receipt_versions_remain_stable_in_run {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (ledgerName : String) (through additional : Nat)
    (plan : ErasureReceipt Core.KeyName)
    (recorded : ∀ key ∈ plan.destroyed, ∃ revision,
      firstSettlementRevision ledgerName (settlementObservations run db ledgerName 0 through) key = some revision) :
    attachSettlementVersions ledgerName (settlementObservations run db ledgerName 0 (through + additional)) plan =
      attachSettlementVersions ledgerName (settlementObservations run db ledgerName 0 through) plan := by
  have splitAtReceipt :
      settlementObservations run db ledgerName 0 (through + additional) =
        settlementObservations run db ledgerName 0 through ++ settlementObservations run db ledgerName through additional := by
    unfold settlementObservations
    rw [← List.filterMap_append, ← List.range'_append_1, Nat.zero_add]
  rw [splitAtReceipt]
  apply receipt_settlement_versions_stable
  intro key inPlan
  obtain ⟨revision, found⟩ := recorded key inPlan
  refine ⟨revision, found, ?_⟩
  intro next later
  obtain ⟨first, beforeBoundary, _, _, _, _, _, revisionAt, _⟩ :=
    first_receipt_revision_is_a_committed_settlement run db ledgerName through found
  obtain ⟨last, afterBoundary, _, _, _, _, _, _, nextAt, _, _, _⟩ := projected_settlement_revision run later
  have monotone := ledger_revision_mono run db (show first + 1 ≤ last + 1 by omega)
  rwa [revisionAt, nextAt] at monotone

end RTDB.System.Assumptions
