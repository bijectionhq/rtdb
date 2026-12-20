import RTDB.Core.Resolve
import RTDB.Core.Temporal.Fold
import RTDB.Core.Temporal.History

namespace RTDB.Core.Temporal.Controls

private def readsThroughCut := Basis.mk 10 20 11

private def ignoresLaterErase (basis : Basis) (time : Int) (erase : Bool) : Admission :=
  if basis.cut < time then .skip else admitEvent basis time erase false

theorem ignoring_later_erase_changes_the_outcome :
    ignoresLaterErase readsThroughCut 20 true = .skip ∧
      admitEvent readsThroughCut 20 true false = .apply := by
  decide

theorem applying_the_cap_to_erase_resurrects_predecessors :
    admitEvent { readsThroughCut with cap := 10 } 10 true false = .apply ∧
      admitEvent { readsThroughCut with cap := 10 } 10 false false = .skip := by
  decide

theorem timestamp_only_cannot_order_a_batch :
    let first : Event Nat Unit := ⟨1, ⟨10, 0⟩, .erase⟩
    let next : Event Nat Unit := ⟨1, ⟨10, 1⟩, .erase⟩
    first.time = next.time ∧ orderedAfter first next = true ∧ orderedAfter next first = false := by
  decide

theorem a_later_put_overrides_only_its_span_after_a_same_batch_delete :
    let history : List (Event Nat Nat) := [
      ⟨0, ⟨1, 0⟩, .put 20 ⟨0, 10⟩⟩,
      ⟨0, ⟨2, 0⟩, .delete ⟨3, 7⟩⟩,
      ⟨0, ⟨2, 1⟩, .put 35 ⟨5, 8⟩⟩]
    let basis : Basis := ⟨2, 2, 3⟩
    [(1, 6), (2, 2), (2, 3), (2, 5), (2, 7), (2, 8), (2, 10)].map
        (fun (system, valid) => visibleValue history basis 0 system valid) =
      [some 20, some 20, none, some 35, some 35, some 20, none] := by
  have three (a b c : Event Nat Nat) : [a, b, c].mergeSort newestFirst =
      List.merge ([a, b].mergeSort newestFirst) [c] newestFirst := by
    simpa using List.mergeSort_append (le := newestFirst) [a, b] [c] (by simp) (by simp)
  simp [visibleValue, winner, liveEvents, inCut, liveIn, gated, erases, Event.earlier, three,
    Event.covers, Event.time, Event.ordinal, newestFirst, Operation.valid, Operation.isErase,
    Operation.erasesAt, RTDB.Core.Span.mem]

private def accounts : TableRef := ⟨"public", "accounts"⟩

private def debitIid : Iid := Vector.replicate 16 0

private def creditIid : Iid := Vector.replicate 16 1

private def accountWrite (iid : Iid) (balance : Nat) : Op Nat :=
  .put accounts iid ⟨0, 10⟩ balance

private inductive AccountRequest where
  | put (balance : Nat)
  | require (balance : Nat)

private def accountResolver : Resolve.Resolver (Option Nat) AccountRequest Nat Unit where
  decide current
    | .put balance => .ok [accountWrite debitIid balance]
    | .require balance => if current = some balance then .ok [] else .error ()
  apply current
    | .put _ _ _ balance => some balance
    | _ => current

theorem committed_state_alone_cannot_decide_a_later_request :
    ¬ ∃ accepts : Option Nat → Bool, ∀ priorWrites : List Nat,
      accepts none = (Resolve.evaluate accountResolver none
        (priorWrites.map AccountRequest.put ++ [.require 20])).isOk := by
  rintro ⟨accepts, agrees⟩
  have before : accepts none = false := agrees []
  have after : accepts none = true := agrees [20]
  rw [before] at after
  contradiction

private def accountsMachine (initial : Nat × Nat) : Machine (Nat × Nat) (Batch Nat) :=
  ⟨initial, fun state batch => batch.ops.foldl (fun (debit, credit) op =>
    match op with
    | .put _ iid _ balance => if iid = debitIid then (balance, credit) else (debit, balance)
    | _ => (debit, credit)) state⟩

private def transfer (initial : Nat × Nat) (amount : Nat) : Batch Nat :=
  ⟨2, [accountWrite debitIid (initial.1 - amount), accountWrite creditIid (initial.2 + amount)],
    none, none⟩

theorem a_whole_transfer_preserves_balance (initial : Nat × Nat) (amount : Nat)
    (available : amount ≤ initial.1) :
    let posted := RTDB.Core.fold (accountsMachine initial) [.batch (transfer initial amount)]
    posted.1 + posted.2 = initial.1 + initial.2 := by
  have distinct : creditIid ≠ debitIid := by decide
  simp [RTDB.Core.fold, applyEntry, accountsMachine, transfer, accountWrite, distinct]
  omega

theorem publishing_a_transfer_exposes_both_writes :
    let original := (10, 0)
    let pending : Resolve.Staged Nat := ⟨0, Vector.replicate 32 0, transfer original 3⟩
    let pipeline : Resolve.Pipeline Nat := ⟨[], [pending]⟩
    let appliedBalances := fun (p : Resolve.Pipeline Nat) =>
      RTDB.Core.fold (accountsMachine original) (p.applied.filterMap id)
    appliedBalances pipeline = original ∧
      (pipeline.publish ⟨1, pending.digest, true⟩).map appliedBalances = some (7, 3) := by
  decide

theorem visible_half_transfer_breaks_balance :
    let posted := RTDB.Core.fold (accountsMachine (10, 0))
      [.batch ⟨2, [accountWrite debitIid 7], none, none⟩]
    posted.1 + posted.2 ≠ 10 := by
  decide

private def accountPoint (ops : List (Op Nat)) : Except ProjectionRefusal (Option Nat) := do
  let events ← eventsFor [.batch ⟨2, ops, none, none⟩] accounts
  return visibleValue events ⟨2, 2, 3⟩ debitIid 2 3

theorem reversing_operations_inside_one_batch_changes_its_answer :
    let erase : Op Nat := .erase ⟨accounts, [debitIid]⟩ 1
    let putBack := accountWrite debitIid 35
    accountPoint [erase, putBack] = .ok (some 35) ∧
      accountPoint [putBack, erase] = .ok none := by
  change Except.ok (visibleValue
      [⟨debitIid, ⟨2, 0⟩, .erase⟩, ⟨debitIid, ⟨2, 1⟩, .put 35 ⟨0, 10⟩⟩]
      ⟨2, 2, 3⟩ debitIid 2 3) = .ok (some 35) ∧
    Except.ok (visibleValue
      [⟨debitIid, ⟨2, 0⟩, .put 35 ⟨0, 10⟩⟩, ⟨debitIid, ⟨2, 1⟩, .erase⟩]
      ⟨2, 2, 3⟩ debitIid 2 3) = (.ok none : Except ProjectionRefusal (Option Nat))
  simp [visibleValue, winner, liveEvents, inCut, liveIn, gated, erases, Event.earlier,
    Event.covers, Event.time, Event.ordinal, Operation.valid, Operation.isErase,
    Operation.erasesAt, RTDB.Core.Span.mem]

theorem adjacent_spans_at_one_system_end_form_one_row :
    Segments.coalesce [(⟨0, 5⟩, 2), (⟨5, 10⟩, 2)] = [(⟨0, 10⟩, 2)] := by
  rfl

private def writeAt (time : Int) (value : Nat) : Event Nat Nat :=
  ⟨1, ⟨time, 0⟩, .put value ⟨0, 10⟩⟩

theorem out_of_order_writes_cannot_emit_an_answer :
    foldFrom ⟨2, 2, 3⟩ (fun _ => true) none [writeAt 1 10, writeAt 2 20, writeAt 0 30] =
      .error .unsorted := by
  rfl

theorem unordered_events_can_emit_twice :
    let versions : List (Int × Nat) := [(1, 10), (2, 20), (0, 30)]
    let unchecked := versions.zip (RTDB.Core.tMax :: versions.map Prod.fst)
    unchecked.filterMap (fun ((time, value), upper) =>
      if time ≤ 1 ∧ 1 < upper then some value else none) = [10, 30] := by
  decide

theorem taking_the_smaller_position_does_not_cover_both_requests :
    LegacyBasis.coversPositions (LegacyBasis.mergePositions [1] [2]) [2] ∧
      ¬ LegacyBasis.coversPositions (List.zipWith min [1] [2]) [2] := by
  simp [LegacyBasis.mergePositions, LegacyBasis.coversPositions]
  decide

theorem a_timestamp_inside_the_first_second_is_present :
    LegacyBasis.decodeTime (LegacyBasis.encodeTime (some ⟨0, 1⟩)) = some ⟨0, 1⟩ ∧
      LegacyBasis.decodeTime (LegacyBasis.encodeTime (some LegacyBasis.epoch)) = none := by
  decide

theorem equal_offsets_do_not_certify_another_incarnation (current foreign : RTDB.Core.Incarnation)
    (distinct : foreign ≠ current) (through : Nat) :
    ¬ Covers ⟨foreign, through⟩ ⟨current, through⟩ :=
  foreign_incarnation_refused distinct

theorem a_single_installation_allows_inverted_reads (incarnation : RTDB.Core.Incarnation) :
    let first : RTDB.Core.Cut := ⟨incarnation, 1⟩
    let unsampled : RTDB.Core.Cut := ⟨incarnation, 0⟩
    Covers first first ∧ Covers unsampled unsampled ∧ ¬ Covers unsampled first := by
  simp [Covers]

private theorem readsThroughCut_sound :
    readsThroughCut.cut < readsThroughCut.cap ∧ readsThroughCut.cap ≤ readsThroughCut.seen := by decide

private theorem ignoresLaterErase_sound (b : Basis) (t : Int)
    (late : b.cut < t) (known : t ≤ b.seen) :
    ignoresLaterErase b t true = .skip ∧ admitEvent b t true false = .apply := by
  refine ⟨by simp [ignoresLaterErase, late], ?_⟩
  exact (EventAdmission.admit_applies ..).mpr ⟨known, rfl, Or.inl rfl⟩

private theorem debitIid_sound : debitIid ≠ creditIid := by decide

private theorem creditIid_sound (v : Nat) (old : Nat × Nat) :
    RTDB.Core.fold (accountsMachine old) [.batch ⟨2, [accountWrite creditIid v], none, none⟩] =
      (old.1, v) := by
  simp [RTDB.Core.fold, applyEntry, accountsMachine, accountWrite, Ne.symm debitIid_sound]

private theorem accountWrite_sound (v : Nat) (old : Nat × Nat) :
    RTDB.Core.fold (accountsMachine old) [.batch ⟨2, [accountWrite debitIid v], none, none⟩] =
      (v, old.2) := by
  simp [RTDB.Core.fold, applyEntry, accountsMachine, accountWrite]

private theorem accountsMachine_sound (original : Nat × Nat) (x y : Nat) :
    RTDB.Core.fold (accountsMachine original) [.batch ⟨2,
      [accountWrite debitIid x, accountWrite creditIid y], none, none⟩] = (x, y) := by
  simp [RTDB.Core.fold, applyEntry, accountsMachine, accountWrite, Ne.symm debitIid_sound]

private theorem transfer_sound (original : Nat × Nat) (amount : Nat) :
    RTDB.Core.fold (accountsMachine original) [.batch (transfer original amount)] =
      (original.1 - amount, original.2 + amount) :=
  accountsMachine_sound ..

private theorem accountResolver_sound (v : Nat) (s : Option Nat) :
    accountResolver.decide s (.require v) = .ok [] ↔ s = some v := by
  by_cases same : s = some v <;> simp [accountResolver, same]

private theorem accounts_sound (v : Nat) :
    eventsFor [.batch ⟨2, [accountWrite debitIid v], none, none⟩] accounts =
      .ok [⟨debitIid, ⟨2, 0⟩, .put v ⟨0, 10⟩⟩] := by rfl

private theorem accountPoint_sound (v : Nat) :
    accountPoint [accountWrite debitIid v] = .ok (some v) := by
  change Except.ok (visibleValue [⟨debitIid, ⟨2, 0⟩, .put v ⟨0, 10⟩⟩]
    ⟨2, 2, 3⟩ debitIid 2 3) = (.ok (some v) : Except ProjectionRefusal (Option Nat))
  simp [visibleValue, winner, liveEvents, inCut, liveIn, gated, erases, Event.earlier,
    Event.covers, Event.time, Event.ordinal, Operation.valid, Operation.isErase,
    Operation.erasesAt, RTDB.Core.Span.mem]

private theorem writeAt_sound (older newer : Int) (a b : Nat) (lt : older < newer) :
    orderedAfter (writeAt older a) (writeAt newer b) = true := by
  simp [orderedAfter, writeAt, Event.earlier, Event.time, lt]

end RTDB.Core.Temporal.Controls
