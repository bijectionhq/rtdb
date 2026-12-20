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

def admitsRecorded («at» : Nat) (pendingReceipt : Option (Nat × Bool)) : Prop :=
  pendingReceipt = some («at», true)

theorem recording_an_erase_requires_the_exact_pending_position {«at» pendingAt : Nat} {pending : Bool}
    (admitted : admitsRecorded «at» (some (pendingAt, pending))) : pendingAt = «at» ∧ pending = true := by
  have pair : (pendingAt, pending) = («at», true) := Option.some.inj admitted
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
  rw [ite_eq_right cleared, terminal, original] <;> rfl

def needsMasking (newest masked : Option Nat) : Prop :=
  ∃ «at», newest = some «at» ∧ ∀ before, masked = some before → before < «at»

theorem a_new_ledger_entry_requires_masking_an_unrooted_publication {newest masked : Nat}
    (fresh : masked < newest) : needsMasking (some newest) (some masked) := by
  refine ⟨newest, rfl, ?_⟩
  intro before same
  rw [← Option.some.inj same]
  exact fresh

/-! A recovered `EraseRecorded`: `ensure_pending_ledger_entry` re-drives the key publication and the masking mark
for the entry it finds, so an attempt that stopped after publishing the keys and before advancing the mark is
acknowledged only with a mark covering the entry. -/

inductive LedgerEntry where
  | recorded (position : Nat) | write (position : Nat) | missingNotice
  deriving DecidableEq

/-- `arm::ledger_entry`: the first written receipt position, else an owed notice at a receipt position. -/
def ledgerEntry (receiptAt : Nat) (written : List Nat) (owed : Option Nat) : LedgerEntry :=
  if receiptAt ∈ written then .recorded receiptAt
  else if receiptAt - 1 ∈ written then .recorded (receiptAt - 1)
  else match owed with
  | some position => if position ∈ erasePositions receiptAt then .write position else .missingNotice
  | none => .missingNotice

/-- The durable effects of a ledger attempt: written entries, published entry keys and the database's masking mark. -/
structure LedgerStore where
  listed : List Nat
  published : List Nat
  mark : Option Nat

/-- The masking mark register's monotone advance. -/
def raiseMark : Option Nat → Nat → Nat
  | none, position => position
  | some masked, position => max masked position

/-- `publish_and_mark_ledger_entry`: publish the entry's keys, then advance the mark. -/
def publishAndMark (store : LedgerStore) (position : Nat) : LedgerStore :=
  { store with published := position :: store.published, mark := some (raiseMark store.mark position) }

/-- The fresh mark read after the advance, accepted only when it covers the entry. -/
def markRead (store : LedgerStore) (position : Nat) : Option Nat :=
  match store.mark with
  | some masked => if position ≤ masked then some masked else none
  | none => none

/-- The entry a pending erase uses: a recorded one as found, or the owed one written now. -/
def entryToMark (store : LedgerStore) (receiptAt : Nat) (owed : Option Nat) : Option (LedgerStore × Nat) :=
  match ledgerEntry receiptAt store.listed owed with
  | .recorded position => some (store, position)
  | .write position => some ({ store with listed := store.listed ++ [position] }, position)
  | .missingNotice => none

/-- `ensure_pending_ledger_entry`: both the recorded and the written arm flow through publication and marking. -/
def ensurePending (store : LedgerStore) (receiptAt : Nat) (owed : Option Nat) :
    Option (LedgerStore × Nat × Nat) :=
  match entryToMark store receiptAt owed with
  | none => none
  | some (written, position) =>
    match markRead (publishAndMark written position) position with
    | none => none
    | some masked => some (publishAndMark written position, position, masked)

/-- `admit_erase_recorded`: the exact pending receipt, a ledger entry at a receipt position, and a covering mark. -/
abbrev admitsRecordedErase (receiptAt ledgerAt maskedThrough : Nat) (pending : Option (Nat × Bool)) : Prop :=
  pending = some (receiptAt, true) ∧ ledgerAt ∈ erasePositions receiptAt ∧ ledgerAt ≤ maskedThrough

/-- A reader masks an entry when the mark it reads covers it. -/
abbrev masks (mark : Option Nat) (entry : Nat) : Prop :=
  ∃ masked, mark = some masked ∧ entry ≤ masked

/-- The durable state of an attempt that wrote its entry and published its keys, then stopped before the mark. -/
def stoppedBeforeMark (store : LedgerStore) (position : Nat) : LedgerStore :=
  { store with listed := store.listed ++ [position], published := position :: store.published }

theorem raise_mark_covers (mark : Option Nat) (position : Nat) : position ≤ raiseMark mark position := by
  cases mark with
  | none => exact Nat.le_refl position
  | some masked => exact Nat.le_max_right masked position

theorem publish_and_mark_reads_its_mark (store : LedgerStore) (position : Nat) :
    markRead (publishAndMark store position) position = some (raiseMark store.mark position) := by
  simp [markRead, publishAndMark, raise_mark_covers]

theorem entry_to_mark_names_a_receipt_position {store written : LedgerStore} {receiptAt position : Nat}
    {owed : Option Nat} (entry : entryToMark store receiptAt owed = some (written, position)) :
    position ∈ erasePositions receiptAt ∧ position ∈ written.listed ∧ written.mark = store.mark := by
  unfold entryToMark ledgerEntry at entry
  by_cases current : receiptAt ∈ store.listed
  · simp [current] at entry
    obtain ⟨rfl, rfl⟩ := entry
    exact ⟨by simp [erasePositions], current, rfl⟩
  · by_cases previous : receiptAt - 1 ∈ store.listed
    · simp [current, previous] at entry
      obtain ⟨rfl, rfl⟩ := entry
      exact ⟨by simp [erasePositions], previous, rfl⟩
    · cases owed with
      | none => simp [current, previous] at entry
      | some owed =>
        by_cases owes : owed ∈ erasePositions receiptAt
        · simp [current, previous, owes] at entry
          obtain ⟨rfl, rfl⟩ := entry
          exact ⟨owes, by simp, rfl⟩
        · simp [current, previous, owes] at entry

theorem ensure_pending_of_entry {store written : LedgerStore} {receiptAt position : Nat} {owed : Option Nat}
    (entry : entryToMark store receiptAt owed = some (written, position)) :
    ensurePending store receiptAt owed =
      some (publishAndMark written position, position, raiseMark written.mark position) := by
  simp only [ensurePending, entry, publish_and_mark_reads_its_mark]

theorem a_recovered_erase_carries_a_mark_covering_its_entry {store next : LedgerStore}
    {receiptAt ledgerAt masked : Nat} {owed : Option Nat}
    (ensured : ensurePending store receiptAt owed = some (next, ledgerAt, masked)) :
    ledgerAt ∈ erasePositions receiptAt ∧ ledgerAt ∈ next.listed ∧ ledgerAt ∈ next.published ∧
      next.mark = some masked ∧ ledgerAt ≤ masked := by
  cases entry : entryToMark store receiptAt owed with
  | none => simp [ensurePending, entry] at ensured
  | some pair =>
    obtain ⟨written, position⟩ := pair
    rw [ensure_pending_of_entry entry] at ensured
    simp only [Option.some.injEq, Prod.mk.injEq] at ensured
    obtain ⟨rfl, rfl, rfl⟩ := ensured
    obtain ⟨positioned, listed, _⟩ := entry_to_mark_names_a_receipt_position entry
    exact ⟨positioned, listed, by simp [publishAndMark], rfl, raise_mark_covers _ _⟩

theorem a_recovered_erase_is_admitted_at_its_pending_receipt {store next : LedgerStore}
    {receiptAt ledgerAt masked : Nat} {owed : Option Nat}
    (ensured : ensurePending store receiptAt owed = some (next, ledgerAt, masked)) :
    admitsRecordedErase receiptAt ledgerAt masked (some (receiptAt, true)) :=
  let recovered := a_recovered_erase_carries_a_mark_covering_its_entry ensured
  ⟨rfl, recovered.1, recovered.2.2.2.2⟩

theorem an_acknowledgement_below_its_entry_is_refused {receiptAt ledgerAt maskedThrough : Nat}
    {pending : Option (Nat × Bool)} (below : maskedThrough < ledgerAt) :
    ¬ admitsRecordedErase receiptAt ledgerAt maskedThrough pending :=
  fun admitted => Nat.lt_irrefl ledgerAt (Nat.lt_of_le_of_lt admitted.2.2 below)

theorem a_listed_receipt_entry_is_recorded {receiptAt position : Nat} {written : List Nat} (owed : Option Nat)
    (receipt : position ∈ erasePositions receiptAt) (listed : position ∈ written) :
    ∃ ledgerAt, ledgerEntry receiptAt written owed = .recorded ledgerAt := by
  unfold ledgerEntry
  by_cases current : receiptAt ∈ written
  · exact ⟨receiptAt, ite_eq_left current⟩
  · have previous : receiptAt - 1 ∈ written := by
      simp [erasePositions] at receipt
      rcases receipt with same | same
      · subst same
        exact absurd listed current
      · subst same
        exact listed
    exact ⟨receiptAt - 1, by rw [ite_eq_right current, ite_eq_left previous]⟩

theorem entry_to_mark_of_recorded {store : LedgerStore} {receiptAt ledgerAt : Nat} {owed : Option Nat}
    (recorded : ledgerEntry receiptAt store.listed owed = .recorded ledgerAt) :
    entryToMark store receiptAt owed = some (store, ledgerAt) := by
  simp only [entryToMark, recorded]

/-- Recovery from a stop after key publication and before the mark advance raises the mark before acknowledging. -/
theorem recovery_after_a_stop_before_the_mark_raises_it (store : LedgerStore) {receiptAt position : Nat}
    (owed : Option Nat) (receipt : position ∈ erasePositions receiptAt) :
    ∃ ledgerAt, ensurePending (stoppedBeforeMark store position) receiptAt owed =
        some (publishAndMark (stoppedBeforeMark store position) ledgerAt, ledgerAt, raiseMark store.mark ledgerAt) ∧
      ledgerAt ∈ erasePositions receiptAt ∧ ledgerAt ≤ raiseMark store.mark ledgerAt := by
  have listed : position ∈ (stoppedBeforeMark store position).listed := by simp [stoppedBeforeMark]
  obtain ⟨ledgerAt, recorded⟩ := a_listed_receipt_entry_is_recorded owed receipt listed
  have entry := entry_to_mark_of_recorded recorded
  exact ⟨ledgerAt, ensure_pending_of_entry entry, (entry_to_mark_names_a_receipt_position entry).1,
    raise_mark_covers store.mark ledgerAt⟩

theorem raising_a_mark_keeps_its_masks {mark : Option Nat} {entry : Nat} (position : Nat)
    (masked : masks mark entry) : masks (some (raiseMark mark position)) entry := by
  obtain ⟨through, rfl, covered⟩ := masked
  exact ⟨max through position, rfl, Nat.le_trans covered (Nat.le_max_left through position)⟩

/-- Later advances of the monotone mark register. -/
def raiseAll (mark : Option Nat) : List Nat → Option Nat
  | [] => mark
  | position :: later => raiseAll (some (raiseMark mark position)) later

theorem raise_all_keeps_masks {entry : Nat} (later : List Nat) :
    ∀ {mark : Option Nat}, masks mark entry → masks (raiseAll mark later) entry := by
  induction later with
  | nil =>
    intro mark masked
    simpa [raiseAll] using masked
  | cons position later keeps =>
    intro mark masked
    simpa [raiseAll] using keeps (raising_a_mark_keeps_its_masks position masked)

/-- A reader of a cut before the erase reads the register fresh, so it masks the acknowledged entry from then on. -/
theorem a_reader_of_an_earlier_cut_masks_a_recovered_erase {store next : LedgerStore}
    {receiptAt ledgerAt masked : Nat} {owed : Option Nat}
    (ensured : ensurePending store receiptAt owed = some (next, ledgerAt, masked)) (later : List Nat) :
    masks (raiseAll next.mark later) ledgerAt := by
  obtain ⟨_, _, _, marked, covered⟩ := a_recovered_erase_carries_a_mark_covering_its_entry ensured
  exact raise_all_keeps_masks later ⟨masked, marked, covered⟩

/-- The rejected recovery arm: return the recorded entry without re-driving publication and the mark. -/
def bypassRecorded (store : LedgerStore) (receiptAt : Nat) (owed : Option Nat) : Option (LedgerStore × Nat × Nat) :=
  match entryToMark store receiptAt owed with
  | some (written, position) => some (written, position, position)
  | none => none

/-- The control the shell rejects: the bypass passes admission yet leaves a never-marked entry unmasked. -/
theorem bypassing_recovery_acknowledges_an_unmasked_erase (store : LedgerStore) {receiptAt position : Nat}
    (owed : Option Nat) (receipt : position ∈ erasePositions receiptAt) (unmarked : store.mark = none) :
    ∃ next ledgerAt masked, bypassRecorded (stoppedBeforeMark store position) receiptAt owed =
        some (next, ledgerAt, masked) ∧
      admitsRecordedErase receiptAt ledgerAt masked (some (receiptAt, true)) ∧ ¬ masks next.mark ledgerAt := by
  have listed : position ∈ (stoppedBeforeMark store position).listed := by simp [stoppedBeforeMark]
  obtain ⟨ledgerAt, recorded⟩ := a_listed_receipt_entry_is_recorded owed receipt listed
  have entry := entry_to_mark_of_recorded recorded
  refine ⟨stoppedBeforeMark store position, ledgerAt, ledgerAt, by simp only [bypassRecorded, entry],
    ⟨rfl, (entry_to_mark_names_a_receipt_position entry).1, Nat.le_refl ledgerAt⟩, ?_⟩
  rintro ⟨through, marked, _⟩
  simp [stoppedBeforeMark, unmarked] at marked

namespace Inventory

/-- Each new physical destination has its own identity, even when it carries identical logical bytes.
    A repeated registration of the same destination adds no new discharge obligation. -/
inductive Origin where
  | create | copy | compact | snapshot | transfer | restore
  deriving DecidableEq

structure Birth (α : Type) where
  kind : Origin
  identity : α
  deriving DecidableEq

variable {α : Type} [DecidableEq α]

/-- Open the frozen scope independently of the reports. Repeated evidence is refused before projection. -/
def admit (history : List (Birth α)) (report : List α) : Bool :=
  decide report.Nodup &&
    (history.all fun event => decide (event.identity ∈ report)) &&
    (report.all fun id => decide (id ∈ history.map Birth.identity))

theorem covered_birth {history : List (Birth α)} {report : List α} {event : Birth α}
    (accepted : admit history report = true) (born : event ∈ history) : event.identity ∈ report := by
  unfold admit at accepted
  have covers := (Bool.and_eq_true.mp (Bool.and_eq_true.mp accepted).1).2
  exact of_decide_eq_true (List.all_eq_true.mp covers event born)

theorem exact_inventory {history : List (Birth α)} {report : List α}
    (accepted : admit history report = true) :
    report.Nodup ∧ ∀ id, id ∈ report ↔ id ∈ history.map Birth.identity := by
  have parts := Bool.and_eq_true.mp accepted
  refine ⟨of_decide_eq_true (Bool.and_eq_true.mp parts.1).1, ?_⟩
  intro id
  constructor
  · intro reported
    exact of_decide_eq_true (List.all_eq_true.mp parts.2 id reported)
  · intro present
    obtain ⟨event, born, rfl⟩ := List.mem_map.mp present
    exact covered_birth accepted born

/-- The sealed journal is newest first. The semantic history is in publication order. -/
def reload (journal : List (Birth α)) : List (Birth α) := journal.reverse

theorem persist_reload (journal : List (Birth α)) (event : Birth α) :
    reload (event :: journal) = reload journal ++ [event] := by
  simp [reload]

/-- The lost reply gives no permission to forget a possible destination.
    The same future report must survive either durable prefix and every later registration. -/
inductive Crash (journal : List (Birth α)) (event : Birth α) : List (Birth α) → Prop where
  | before : Crash journal event journal
  | after : Crash journal event (event :: journal)

theorem crash_continuations {journal disk : List (Birth α)} {event : Birth α}
    (stop : Crash journal event disk) (later : List (Birth α)) (report : List α) :
    admit (reload (later.reverse ++ disk)) report =
      admit (reload journal ++ later) report ∨
    admit (reload (later.reverse ++ disk)) report =
      admit (reload journal ++ [event] ++ later) report := by
  cases stop with
  | before => left; simp [reload]
  | after => right; simp [reload, List.append_assoc]

theorem restored_copy_reopens {history : List (Birth α)} {report : List α} {id : α}
    (missing : id ∉ report) :
    admit (history ++ [⟨.restore, id⟩]) report = false := by
  cases h : admit (history ++ [⟨.restore, id⟩]) report with
  | false => rfl
  | true => exact False.elim (missing (covered_birth (event := ⟨.restore, id⟩) h (by simp)))

theorem equal_count_omits_sibling_ordinal :
    let history : List (Birth (Nat × Nat)) := [⟨.snapshot, (9, 7)⟩, ⟨.transfer, (9, 8)⟩]
    let report := [(9, 7), (9, 7)]
    history.length = report.length ∧ admit history report = false ∧
      admit history [(9, 8), (9, 7)] = true := by decide

/-- The two create-only registrations are read through the family media before
the first object write. A partial registration is visible but authorizes no send.
The certificate is another destination of the same captured attempt. -/
structure Shipment (α : Type) where
  bucket : α
  certificate : Nat
  base : Nat
  suffix : List Nat
  deriving DecidableEq

def Shipment.destinations (s : Shipment α) := s.base :: (s.suffix ++ [s.certificate])

def dispatch (east west : List (Shipment α)) (s : Shipment α) : List Nat :=
  if s ∈ east ∧ s ∈ west then s.destinations else []

def Shipment.birth (s : Shipment α) : Birth α := ⟨.snapshot, s.bucket⟩

/-- RegionalMedium.create_exact linearizes at put_if(Absent). An interrupted
call with no effect contributes nothing. A landed create contributes its body
even without a reply. A conflict or retry leaves the first binding intact. -/
def register (held : List (Shipment α)) (offer : Shipment α) : List (Shipment α) :=
  if offer.certificate ∈ held.map Shipment.certificate then held else offer :: held

def registrations (offers : List (Shipment α)) := offers.foldl register []

theorem registration_retained (offers : List (Shipment α)) (cut : Nat) :
    registrations (offers.take cut) ⊆ registrations offers := by
  have keep (tail held : List (Shipment α)) : held ⊆ tail.foldl register held := by
    induction tail generalizing held with
    | nil => intro s present; exact present
    | cons offer rest ih =>
      intro s present
      have step : s ∈ register held offer := by
        unfold register
        split
        · exact present
        · exact List.mem_cons_of_mem _ present
      exact ih (register held offer) step
  have extension := keep (offers.drop cut) (registrations (offers.take cut))
  unfold registrations at extension ⊢
  rw [← List.foldl_append, List.take_append_drop] at extension
  exact extension

/-- Separate observations can occur at different cuts. A replacement writer
can race either observation, but cannot overwrite an occupied locator. -/
theorem dispatched_covered {east west : List (Shipment α)} {s : Shipment α} {object : Nat}
    (i j : Nat)
    (sent : object ∈ dispatch (registrations (east.take i)) (registrations (west.take j)) s) :
    s ∈ registrations east ∧ s ∈ registrations west ∧ object ∈ s.destinations := by
  unfold dispatch at sent
  split at sent
  · rename_i registered
    exact ⟨registration_retained east i registered.1, registration_retained west j registered.2, sent⟩
  · simp at sent

theorem dispatched_bucket_covered {east west : List (Shipment α)} {s : Shipment α} {object : Nat}
    (i j : Nat)
    (sent : object ∈ dispatch (registrations (east.take i)) (registrations (west.take j)) s)
    {report : List α}
    (accepted : admit ((registrations east ++ registrations west).map Shipment.birth) report = true) :
    s.bucket ∈ report := by
  have first := (dispatched_covered i j sent).1
  exact covered_birth (event := s.birth) accepted
    (List.mem_map.mpr ⟨s, List.mem_append.mpr (Or.inl first), rfl⟩)

theorem interrupted_registration_control :
    let first : Shipment Nat := ⟨1, 11, 7, [8]⟩
    let conflict : Shipment Nat := ⟨2, 11, 7, [9]⟩
    let next : Shipment Nat := ⟨2, 12, 7, [9]⟩
    registrations [first, first, conflict, next] = [next, first] ∧
      dispatch (registrations [first]) [] first = [] ∧
      dispatch (registrations [first]) (registrations [conflict]) first = [] ∧
      dispatch (registrations [first, next]) (registrations [first]) first = [7, 8, 11] := by decide

theorem independent_snapshot_control :
    let old : Shipment Nat := ⟨1, 11, 7, []⟩
    let current : Shipment Nat := ⟨2, 12, 7, []⟩
    dispatch [old] [] old = [] ∧
      7 ∈ dispatch [old] [old] old ∧
      admit [old.birth, current.birth] [2, 3] = false ∧
      admit [old.birth, old.birth, current.birth] [1, 2] = true := by decide

/-- The selected batch's operation census survives the create-only archive CAS.
    A proposal does not serve a retired receipt. -/
inductive Archive where
  | prepared (ordinals : List Nat)
  | published (ordinals : List Nat)

def publish : Archive → Archive
  | .prepared ids | .published ids => .published ids

def retiredStatus (ordinal : Nat) : Archive → Bool
  | .prepared _ => false
  | .published ids => decide (ordinal ∈ ids)

/-- A losing publisher can use the installed body only if the ledger comparison succeeds.
    All future status queries, including an unrecorded sibling, then agree with the live selector. -/
def retire (ledger : List Nat) : Archive → Option Archive
  | .prepared _ => none
  | .published ids => if ledger = ids then some (.published ids) else none

theorem retirement_preserves_queries {ledger : List Nat} {winner kept : Archive}
    (removed : retire ledger winner = some kept) (ordinal : Nat) :
    retiredStatus ordinal kept = decide (ordinal ∈ ledger) := by
  cases winner with
  | prepared => simp [retire] at removed
  | published ids =>
    simp only [retire] at removed
    split at removed
    · rename_i same
      have kept_eq := Option.some.inj removed
      subst kept
      simp [retiredStatus, same]
    · contradiction

theorem interrupted_archive_retry (ids : List Nat) (ordinal : Nat) :
    retiredStatus ordinal (.prepared ids) = false ∧
    ∀ disk ∈ [Archive.prepared ids, Archive.published ids],
      retire ids (publish disk) = some (.published ids) ∧
      retiredStatus ordinal (publish disk) = decide (ordinal ∈ ids) := by
  refine ⟨rfl, ?_⟩
  intro disk possible
  simp only [List.mem_cons, List.not_mem_nil, or_false] at possible
  rcases possible with rfl | rfl <;> simp [publish, retire, retiredStatus]

end Inventory

end RTDB.Erase.Receipts
