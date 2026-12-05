import RTDB.Core.Resolve
import RTDB.Reclaim.Native

namespace RTDB.Erase.Receipts

export RTDB.Core.Resolve.Receipt (erase_redacts_receipt retry_unverifiable_definite)

structure ErasureReceipt (Key : Type) where
  eraseAt : Nat
  rotatedAt : Nat
  generation : Nat
  destroyed : List Key
  settlementVersions : List Nat
  deadlineEvidence : Int
  qualified : Bool

def issue_receipt (planned : ErasureReceipt Key) (settled : Key → Bool) : Option (ErasureReceipt Key) :=
  if planned.destroyed.all settled then some planned else none

theorem receipt_exact (plan : ErasureReceipt Key) (settled : Key → Bool) (receipt : ErasureReceipt Key) :
    issue_receipt plan settled = some receipt ↔
      receipt = plan ∧ ∀ key ∈ plan.destroyed, settled key = true := by
  constructor
  · intro issued
    unfold issue_receipt at issued
    split at issued
    · rename_i allSettled
      exact ⟨(Option.some.inj issued).symm, List.all_eq_true.mp allSettled⟩
    · contradiction
  · rintro ⟨rfl, allSettled⟩
    unfold issue_receipt
    rw [ite_eq_left (List.all_eq_true.mpr allSettled)]

theorem receipt_deterministic (plan : ErasureReceipt Key) (firstState laterState : Key → Bool)
    (first later : ErasureReceipt Key)
    (firstIssue : issue_receipt plan firstState = some first)
    (laterIssue : issue_receipt plan laterState = some later) :
    first = later := by
  have firstMatches := ((receipt_exact plan firstState first).mp firstIssue).1
  have laterMatches := ((receipt_exact plan laterState later).mp laterIssue).1
  exact firstMatches.trans laterMatches.symm

def committedSettlement (database : String) (key : RTDB.Core.KeyName) :
    RTDB.Reclaim.Native.Observation → Option Nat
  | .committed owner cas =>
    match cas.edit with
    | .settle identity =>
      if owner = database ∧ identity = ⟨.key key, none⟩ then some cas.replacement else none
    | _ => none
  | _ => none

def firstSettlementRevision (database : String) (observations : List RTDB.Reclaim.Native.Observation)
    (key : RTDB.Core.KeyName) : Option Nat :=
  (observations.filterMap (committedSettlement database key)).min?

theorem first_settlement_revision_recorded {database key observations revision}
    (settled : firstSettlementRevision database observations key = some revision) :
    ∃ observation ∈ observations, committedSettlement database key observation = some revision := by
  unfold firstSettlementRevision at settled
  exact List.mem_filterMap.mp (List.min?_eq_some_iff.mp settled).1

theorem first_settlement_revision_stable {database key observations additional revision}
    (settled : firstSettlementRevision database observations key = some revision)
    (later : ∀ next ∈ additional.filterMap (committedSettlement database key), revision ≤ next) :
    firstSettlementRevision database (observations ++ additional) key = some revision := by
  unfold firstSettlementRevision at settled ⊢
  rw [List.filterMap_append, List.min?_eq_some_iff]
  obtain ⟨recorded, earliest⟩ := List.min?_eq_some_iff.mp settled
  refine ⟨List.mem_append.mpr (Or.inl recorded), ?_⟩
  intro next member
  exact (List.mem_append.mp member).elim (earliest next) (later next)

def attachSettlementVersions (database : String) (observations : List RTDB.Reclaim.Native.Observation)
    (plan : ErasureReceipt RTDB.Core.KeyName) : Option (ErasureReceipt RTDB.Core.KeyName) :=
  let versions := plan.destroyed.map (firstSettlementRevision database observations)
  if versions.all Option.isSome then
    some { plan with settlementVersions := versions.filterMap id }
  else none

theorem receipt_settlement_versions_stable {database observations additional}
    (plan : ErasureReceipt RTDB.Core.KeyName)
    (ready : ∀ key ∈ plan.destroyed, ∃ revision,
      firstSettlementRevision database observations key = some revision ∧
        ∀ next ∈ additional.filterMap (committedSettlement database key), revision ≤ next) :
    attachSettlementVersions database (observations ++ additional) plan =
      attachSettlementVersions database observations plan := by
  unfold attachSettlementVersions
  have same : plan.destroyed.map (firstSettlementRevision database (observations ++ additional)) =
      plan.destroyed.map (firstSettlementRevision database observations) := by
    apply List.map_congr_left
    intro key included
    obtain ⟨revision, settled, later⟩ := ready key included
    rw [first_settlement_revision_stable settled later, settled]
  rw [same]

theorem settlement_revision_ignores_reply_order_and_other_ledgers (key : RTDB.Core.KeyName) :
    firstSettlementRevision "ledger" [
      .committed "ledger" ⟨5, 16, 17, none, 0, .settle ⟨.key key, none⟩⟩,
      .committed "other" ⟨3,  1,  2, none, 0, .settle ⟨.key key, none⟩⟩,
      .committed "ledger" ⟨4, 11, 12, none, 0, .settle ⟨.key key, none⟩⟩] key = some 12 := by
  simp [firstSettlementRevision, committedSettlement]

structure TerminalMarker where
  incarnation : RTDB.Core.Incarnation
  through : RTDB.Core.Pos
  lastRecordDigest : RTDB.Core.Digest
  terminalDigest : RTDB.Core.Digest
  deadline : Int
  deriving DecidableEq

@[simp] def disposalCompletionFromIndex (lookup : RTDB.Core.KeyName → Option Nat)
    (committed confirmed : Option TerminalMarker) (now : Int)
    (destroyed : List RTDB.Core.KeyName) (settled : RTDB.Core.KeyName → Bool) : Option (List Nat) :=
  match confirmed with
  | none => none
  | some arm =>
      if committed = some arm ∧ arm.deadline ≤ now ∧ destroyed.all settled = true then
        let versions := destroyed.map lookup
        if versions.all Option.isSome then some (versions.filterMap id) else none
      else none

def disposalCompletion (database : String) (observations : List RTDB.Reclaim.Native.Observation)
    (committed confirmed : Option TerminalMarker) (now : Int)
    (destroyed : List RTDB.Core.KeyName) (settled : RTDB.Core.KeyName → Bool) : Option (List Nat) :=
  disposalCompletionFromIndex (firstSettlementRevision database observations)
    committed confirmed now destroyed settled

theorem disposal_completion_index_reopens_same_terminal {lookup committed confirmed now destroyed settled result}
    (completed : disposalCompletionFromIndex lookup committed confirmed now destroyed settled = some result) :
    ∃ arm, confirmed = some arm ∧ committed = some arm ∧ arm.deadline ≤ now ∧
      (∀ key ∈ destroyed, settled key = true ∧ ∃ rev, lookup key = some rev) ∧
      result = destroyed.filterMap lookup := by
  cases confirmed with
  | none => simp [disposalCompletionFromIndex] at completed
  | some arm =>
      simp only [disposalCompletionFromIndex] at completed
      split at completed
      · rename_i eligible
        obtain ⟨paired, due, allSettled⟩ := eligible
        split at completed
        · rename_i allRecorded
          refine ⟨arm, rfl, paired, due, ?_, ?_⟩
          · intro key member
            refine ⟨List.all_eq_true.mp allSettled key member, ?_⟩
            have recorded := List.all_eq_true.mp allRecorded _ (List.mem_map_of_mem member)
            cases version : lookup key with
            | none => simp [version] at recorded
            | some rev => exact ⟨rev, rfl⟩
          · simpa [List.filterMap_map, Function.id_comp] using (Option.some.inj completed).symm
        · contradiction
      · contradiction

theorem disposal_completion_reopens_same_terminal {database observations committed confirmed now destroyed settled result}
    (completed : disposalCompletion database observations committed confirmed now destroyed settled = some result) :
    ∃ arm, confirmed = some arm ∧ committed = some arm ∧ arm.deadline ≤ now ∧
      (∀ key ∈ destroyed, settled key = true ∧
        ∃ rev, firstSettlementRevision database observations key = some rev) ∧
      result = destroyed.filterMap (firstSettlementRevision database observations) :=
  disposal_completion_index_reopens_same_terminal completed

theorem disposal_completion_requires_settlement_revision {lookup committed confirmed now destroyed settled key}
    (inScope : key ∈ destroyed) (unrecorded : lookup key = none) :
    disposalCompletionFromIndex lookup committed confirmed now destroyed settled = none := by
  have incomplete : ¬ (destroyed.map lookup).all Option.isSome = true := by
    intro all
    have known := List.all_eq_true.mp all _ (List.mem_map_of_mem inScope)
    simp [unrecorded] at known
  cases confirmed <;> simp [disposalCompletionFromIndex, incomplete]

theorem disposal_completion_requires_committed_marker {database observations committed arm now destroyed settled}
    (wrongMarker : committed ≠ some arm) :
    disposalCompletion database observations committed (some arm) now destroyed settled = none := by
  simp [disposalCompletion, wrongMarker]

theorem disposal_completion_rejects_replaced_predecessor_digest {database observations arm now destroyed settled}
    {replacement : RTDB.Core.Digest} (changed : replacement ≠ arm.lastRecordDigest) :
    disposalCompletion database observations (some { arm with lastRecordDigest := replacement })
      (some arm) now destroyed settled = none := by
  apply disposal_completion_requires_committed_marker
  intro same
  exact changed (congrArg TerminalMarker.lastRecordDigest (Option.some.inj same))

def receipt_order (eraseAt rotationCut receiptAt : Nat) : Prop :=
  eraseAt ≤ rotationCut ∧ rotationCut < receiptAt

structure ReceiptHistory (Key : Type) where
  erasures : Nat → Prop
  rotationGeneration : Nat → Nat → Prop
  receiptCommitted : Nat → ErasureReceipt Key → Prop

def verified (history : ReceiptHistory Key) (receipt : ErasureReceipt Key) (receiptAt : Nat) : Prop :=
  history.erasures receipt.eraseAt ∧
    history.rotationGeneration receipt.rotatedAt receipt.generation ∧
    receipt_order receipt.eraseAt receipt.rotatedAt receiptAt ∧
    history.receiptCommitted receiptAt receipt

theorem verify_sound {history : ReceiptHistory Key} {receipt : ErasureReceipt Key} {receiptAt : Nat}
    (verifiedReceipt : verified history receipt receiptAt) :
    history.erasures receipt.eraseAt ∧ history.rotationGeneration receipt.rotatedAt receipt.generation ∧
      receipt_order receipt.eraseAt receipt.rotatedAt receiptAt ∧ history.receiptCommitted receiptAt receipt :=
  verifiedReceipt

def erasePositions (receiptAt : Nat) : List Nat := [receiptAt, receiptAt - 1]

inductive LedgerDecision where
  | recorded | write (position : Nat) | missingNotice
  deriving DecidableEq

def ledgerDecision (receiptAt : Nat) (listed : List Nat) (owed : Option Nat) : LedgerDecision :=
  if receiptAt ∈ listed ∨ receiptAt - 1 ∈ listed then .recorded
  else match owed with
  | some position => if position ∈ erasePositions receiptAt then .write position else .missingNotice
  | none => .missingNotice

theorem a_timed_erase_can_use_the_record_before_its_receipt (receiptAt : Nat) :
    ledgerDecision receiptAt [receiptAt - 1] none = .recorded := by
  simp [ledgerDecision]

theorem absence_of_both_ledger_entries_and_notice_refuses (receiptAt : Nat) (listed : List Nat)
    (absent : receiptAt ∉ listed) (previous : receiptAt - 1 ∉ listed) :
    ledgerDecision receiptAt listed none = .missingNotice := by
  simp [ledgerDecision, absent, previous]

def admitsRecorded (at : Nat) (pendingReceipt : Option (Nat × Bool)) : Prop :=
  pendingReceipt = some (at, true)

theorem recording_an_erase_requires_the_exact_pending_position {at pendingAt : Nat} {pending : Bool}
    (admitted : admitsRecorded at (some (pendingAt, pending))) : pendingAt = at ∧ pending = true := by
  have pair : (pendingAt, pending) = (at, true) := Option.some.inj admitted
  exact ⟨congrArg Prod.fst pair, congrArg Prod.snd pair⟩

inductive EraseDeadline where
  | due (micros : Int) | elapsed | unknown

def openDeadline : EraseDeadline → Option Int
  | .due micros => some micros
  | _ => none

def retirementDeadline (minimum : Int) : EraseDeadline → Option Int
  | .elapsed => some minimum
  | deadline => openDeadline deadline

theorem a_retirement_deadline_distinguishes_elapsed_from_unknown (minimum : Int) :
    retirementDeadline minimum .elapsed = some minimum ∧ retirementDeadline minimum .unknown = none :=
  ⟨rfl, rfl⟩

def settledDeadline [DecidableEq Basis] (minimum : Int) (position : Basis → Nat)
    (basis : Basis) (pending : Option Basis) (deadlineAt : Nat → EraseDeadline) : Option Int :=
  if pending = some basis then none
  else some (((openDeadline (deadlineAt (position basis))).or
    (openDeadline (deadlineAt (position basis - 1)))).getD minimum)

theorem a_current_pending_receipt_has_no_settled_deadline [DecidableEq Basis]
    (minimum : Int) (position : Basis → Nat) (basis : Basis) (deadlineAt : Nat → EraseDeadline) :
    settledDeadline minimum position basis (some basis) deadlineAt = none := by
  simp [settledDeadline]

theorem a_settled_timed_erase_uses_its_preceding_deadline [DecidableEq Basis]
    {minimum deadline : Int} {position : Basis → Nat} {basis : Basis} {pending : Option Basis}
    {deadlineAt : Nat → EraseDeadline} (cleared : pending ≠ some basis)
    (terminal : openDeadline (deadlineAt (position basis)) = none)
    (original : deadlineAt (position basis - 1) = .due deadline) :
    settledDeadline minimum position basis pending deadlineAt = some deadline := by
  unfold settledDeadline
  rw [if_neg cleared, terminal, original] <;> rfl

def needsMasking (newest masked : Option Nat) : Prop :=
  ∃ at, newest = some at ∧ ∀ before, masked = some before → before < at

theorem a_new_ledger_entry_requires_masking_an_unrooted_publication {newest masked : Nat}
    (fresh : masked < newest) : needsMasking (some newest) (some masked) := by
  refine ⟨newest, rfl, ?_⟩
  intro before same
  rw [← Option.some.inj same]
  exact fresh

end RTDB.Erase.Receipts
