import RTDB.Erase.Forks
import RTDB.Erase.Keys
import RTDB.Erase.Ledger
import RTDB.Erase.Meta
import RTDB.Erase.Physical
import RTDB.Erase.Receipts
import RTDB.Erase.Scope
import RTDB.Erase.Temporal
import RTDB.Erase.Timed
import RTDB.Erase.Views
import RTDB.Writer.Port

namespace RTDB.Erase.Controls

theorem arm_untimed :
    ∃ (p : Timed.ClockBound) (x : Timed.ArmAttempt) (requestedAt now : Int),
      0 < p.budget ∧ x.anchored p ∧ x.deadline + p.skew ≤ now ∧
      Timed.leaseValid p requestedAt now ∧ requestedAt < x.committedAt ∧ x.committedAt ≤ now :=
  Timed.slow_arm_can_leave_stale_lease

theorem a_timely_cas_can_follow_a_late_commit_readback :
    ∃ (p : Timed.ClockBound) (x : Timed.ArmAttempt) (commit : Int),
      commit ≤ x.sampledAt ∧ x.timely p ∧ x.anchored p ∧ commit + p.delay + p.budget < x.deadline := by
  exact ⟨⟨3, 1, 8⟩, ⟨10, 10, 10, 18⟩, 0, by decide,
    ⟨by decide, by decide, by decide⟩, ⟨by decide, by decide⟩, by decide⟩

def gate_ignores_unapplied (cut eraseAt : Nat) (touches due inherited : Bool) : Bool :=
  touches && due && (inherited || decide (cut < eraseAt))

theorem gate_ignores_unapplied_violates_ER7 :
    gate_ignores_unapplied 9 9 true true false = false ∧
      Views.withheld 9 8 9 true true false = true := ⟨rfl, rfl⟩

def backup_ignores_erase_bound (inDomain : Bool) (cut eraseAt : Nat) (clipped : Bool) : Bool :=
  inDomain && decide (cut < eraseAt) && clipped

theorem backup_ignores_erase_bound_violates_G8_5 :
    backup_ignores_erase_bound true 7 9 false = false ∧
      Physical.backup_erased true 7 9 true false = true := ⟨rfl, rfl⟩

theorem parent_cannot_pull_for_child : Forks.child_can_pull (1 : Nat) 2 1 = false := by decide

theorem taking_the_later_inherited_deadline_reopens_a_due_view :
    min (10 : Int) 12 ≤ 11 ∧ ¬ max (10 : Int) 12 ≤ 11 := by
  decide

theorem superseded_publication_can_restore_a_predecessor_wrap :
    let entries : List (Ledger.ManifestEntry Nat) := [⟨1, 1⟩]
    let tainted := fun (_ : Nat) => false
    entries.all (fun entry => !tainted entry.name) = true ∧
      Ledger.admit_publish tainted 2 entries = false := by decide

theorem disposal_receipt_after_terminal_rejected (log : RTDB.Writer.TerminalLog)
    {plannedThrough receiptAt finalPosition planDigest precedingDigest owner epoch : Nat}
    (ended : log.ended finalPosition) (late : finalPosition < receiptAt) :
    Ledger.disposal_receipt plannedThrough receiptAt finalPosition planDigest precedingDigest = false ∧
      ¬ log.effective owner epoch receiptAt := by
  constructor
  · simp [Ledger.disposal_receipt, Nat.ne_of_gt late]
  · intro effective
    exact (Nat.not_le_of_lt late) (log.end_terminal ended owner epoch receiptAt effective)

theorem retaining_plaintext_replica_survives_key_destruction :
    let replicas : Physical.Inventory (Nat × Nat) Nat :=
      ⟨fun _ => False, fun copy => copy = (1, 2), fun _ key => key = 5⟩
    let plan : Receipts.ErasureReceipt Nat := ⟨3, 4, 6, [5], [7], 10, true⟩
    Receipts.issue_receipt plan (· == 5) = some plan ∧
      replicas.recoverable (fun _ => False) (1, 2) :=
  ⟨rfl, Or.inl rfl⟩

theorem footer_loss_can_leave_an_event_page_recoverable :
    let eventPage := 0
    let footer := 1
    let inventory : Physical.Inventory Nat Nat :=
      ⟨fun page => page = eventPage ∨ page = footer, fun _ => False, fun page key => key = page⟩
    let live := fun key : Nat => key = eventPage
    ¬ inventory.recoverable live footer ∧ inventory.recoverable live eventPage := by
  simp [Physical.Inventory.recoverable]

theorem separate_destroy_marker_leaves_an_admitted_create_able_to_publish :
    let checkMarker := fun (marked : Bool) =>
      if marked then Keys.CreateKey.refuseDestroyed else .provision
    let deletedSlot := Keys.KeyState.absent
    let publish := Keys.step .create
    checkMarker false = .provision ∧
      (publish deletedSlot, publish deletedSlot) = (.live, .live) ∧
      checkMarker true = .refuseDestroyed := by
  decide

open RTDB.Repr.Catalog.Statistics in
theorem dropping_sketches_can_leave_a_count_of_erased_rows :
    let stats := fun (rows : List Nat) => writeStats 7 ⟨rows.length, rows⟩ (fun _ => ⟨0, []⟩)
    let left := invalidate [7] (stats [42])
    let right := invalidate [7] (stats [42, 43])
    (left 7).sketches = (right 7).sketches ∧ (left 7).rowCount ≠ (right 7).rowCount := by
  decide

open RTDB.Core.Temporal in
theorem drop_marker_substitutes_absence :
    let write : Event Nat Nat := ⟨1, ⟨1, 0⟩, .put 42 ⟨0, 10⟩⟩
    let marker : Event Nat Nat := ⟨1, ⟨2, 0⟩, .eraseBefore 2⟩
    let basis : Basis := ⟨1, 2, 2⟩
    let window : Window := ⟨⟨0, 10⟩, ⟨0, 10⟩, false⟩
    let keep := RTDB.Erase.Temporal.keepMarker marker
    let drop := fun event => keep event && !event.op.isErase
    let meets := fun iid => iid == 1
    answer ([write, marker].filter keep) basis meets window = .error .erasedUnderView ∧
      answer ([write, marker].filter drop) basis meets window = .ok [] := by
  constructor
  · rfl
  · simp [answer, rows, liveEvents, RTDB.Erase.Temporal.keepMarker, erases,
      Event.earlier, Event.time, Event.ordinal, Operation.isErase, Operation.erasesAt]

open RTDB.Core.Temporal in
theorem newest_cut_changes_a_held_erasure_answer :
    let write : Event Nat Nat := ⟨1, ⟨1, 0⟩, .put 42 ⟨0, 10⟩⟩
    let marker : Event Nat Nat := ⟨1, ⟨2, 0⟩, .eraseBefore 2⟩
    let later : Event Nat Nat := ⟨1, ⟨3, 0⟩, .put 99 ⟨0, 10⟩⟩
    let history := [write, marker, later]
    let held : Basis := ⟨1, 1, 10⟩
    let newest : Basis := ⟨3, 3, 10⟩
    let window : Window := ⟨⟨0, 10⟩, ⟨0, 10⟩, false⟩
    let meets := fun iid => iid == 1
    (answer history held meets window).toOption.map (List.map Row.value) = some [42] ∧
      (answer history newest meets window).toOption.map (List.map Row.value) = some [99] := by
  constructor <;> cbv

theorem one_erased_row_does_not_make_a_lost_page_absent :
    let rows : List (Nat × Nat) := [(5, 10), (6, 12), (5, 21)]
    let masked := fun row : Nat × Nat => row.1 == 5 && decide (row.2 ≤ 20)
    rows.any masked = true ∧ rows.filter (fun row => !masked row) = [(6, 12), (5, 21)] := by
  decide

theorem valid_time_extremes_do_not_identify_a_revoked_version :
    let revoked : Nat × Nat := (0, 100)
    let otherVersions : List (Nat × Nat) := [(0, 50), (50, 100)]
    let bounds := fun (versions : List (Nat × Nat)) =>
      versions.foldl (fun (lo, hi) (lo', hi') => (min lo lo', max hi hi')) (100, 0)
    let visible := fun (versions : List (Nat × Nat)) => versions.filter (· != revoked)
    bounds [revoked] = bounds otherVersions ∧
      visible [revoked] = [] ∧ visible otherVersions = otherVersions := by
  decide

theorem minimum_rewrite_bound_keeps_erased_material :
    Scope.retainRow false (min 7 9) (some 8) = some true ∧
      Scope.retainRow false (Scope.greatestBound [7, 9]) (some 8) = some false := by
  decide

def keyRefusalAsErasure (failure : Views.KeyReadFailure) : Views.DeliveryFailure :=
  match failure with
  | .refused (.erased _) => .erasedUnderView
  | failure => .keyRead failure

theorem key_refusal_cannot_render_a_query_erasure :
    let failure : Views.KeyReadFailure := .refused (.erased 9)
    keyRefusalAsErasure failure = .erasedUnderView ∧
      Views.deliveryFailure false none (some failure) = some (.keyRead failure) := by
  decide

theorem terminal_receipt_cannot_invent_legacy_revision (marker : Receipts.TerminalMarker)
    (key : RTDB.Core.KeyName) :
    Receipts.disposalCompletionFromIndex (fun _ => none) (some marker) (some marker)
      marker.deadline [key] (fun _ => true) = none :=
  Receipts.disposal_completion_requires_settlement_revision (key := key) (by simp) rfl

theorem terminal_receipt_reuses_the_recorded_revision (marker : Receipts.TerminalMarker)
    (key : RTDB.Core.KeyName) (settledAt : Nat) :
    Receipts.disposalCompletionFromIndex (fun candidate => if candidate = key then some settledAt else none)
      (some marker) (some marker) marker.deadline [key] (fun _ => true) = some [settledAt] := by
  simp

end RTDB.Erase.Controls
