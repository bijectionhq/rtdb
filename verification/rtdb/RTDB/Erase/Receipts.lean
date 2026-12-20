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

/-- The durable effects of a ledger attempt: written entries, published entry keys and the database's masking mark. -/
structure LedgerStore where
  written : Nat → Bool
  published : List Nat
  mark : Option Nat

/-- The masking mark register's monotone advance. -/
def raiseMark : Option Nat → Nat → Nat
  | none, position => position
  | some masked, position => max masked position

/-- The notice is recovered by folding the committed log, independently of the listing.
An adjacent timed entry neither pays this notice nor supplies the held reader’s deadline. -/
def recordOwed (store : LedgerStore) (position : Nat) : LedgerStore :=
  { store with written := fun atPos => decide (atPos = position) || store.written atPos }

inductive PublicationCut where
  | beforeEntry | prepared | keys | marked

/-- Durable prefixes of record_owed_entry and publish_mask_in, before any reader refresh.
A stop during key publication has no mark advance and must also re-drive publication. -/
def interrupt (store : LedgerStore) (position : Nat) (cut : PublicationCut) : LedgerStore :=
  let written := recordOwed store position
  let published := { written with published := position :: written.published }
  match cut with
  | .beforeEntry => store
  | .prepared => written
  | .keys => published
  | .marked => { published with mark := some (raiseMark published.mark position) }

/-- A reader masks an entry when the mark it reads covers it. -/
abbrev masks (mark : Option Nat) (entry : Nat) : Prop :=
  ∃ masked, mark = some masked ∧ entry ≤ masked

theorem raise_mark_covers (mark : Option Nat) (position : Nat) : position ≤ raiseMark mark position := by
  cases mark with
  | none => exact Nat.le_refl position
  | some masked => exact Nat.le_max_right masked position

theorem stopped_publication_keeps_mark (store : LedgerStore) (position : Nat) (cut : PublicationCut)
    (early : cut ≠ .marked) : (interrupt store position cut).mark = store.mark := by
  cases cut <;> simp [interrupt, recordOwed] at *

theorem recovery_after_a_stop_before_the_mark_raises_it (store : LedgerStore) (position : Nat)
    (cut : PublicationCut) :
    let resumed := interrupt (interrupt store position cut) position .marked
    resumed.written position = true ∧ position ∈ resumed.published ∧ masks resumed.mark position := by
  let disk := interrupt store position cut
  have landed : (recordOwed disk position).written position = true := by simp [recordOwed]
  exact ⟨landed, List.mem_cons_self .., _, rfl, raise_mark_covers (recordOwed disk position).mark position⟩

theorem adjacent_entry_cannot_pay_new_notice :
    let disk : LedgerStore := ⟨fun p => decide (p = 7), [7], some 7⟩
    ¬ masks (interrupt disk 8 .keys).mark 8 ∧ (recordOwed disk 8).written 8 = true := by
  simp [interrupt, masks, recordOwed]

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
theorem a_reader_of_an_earlier_cut_masks_a_recovered_erase (store : LedgerStore) (position : Nat)
    (cut : PublicationCut) (later : List Nat) :
    masks (raiseAll (interrupt (interrupt store position cut) position .marked).mark later) position :=
  raise_all_keeps_masks later (recovery_after_a_stop_before_the_mark_raises_it store position cut).2.2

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
  have covers := (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp accepted).1).2
  exact of_decide_eq_true (List.all_eq_true.mp covers event born)

theorem exact_inventory {history : List (Birth α)} {report : List α}
    (accepted : admit history report = true) :
    report.Nodup ∧ ∀ id, id ∈ report ↔ id ∈ history.map Birth.identity := by
  have parts := Bool.and_eq_true_iff.mp accepted
  refine ⟨of_decide_eq_true (Bool.and_eq_true_iff.mp parts.1).1, ?_⟩
  intro id
  constructor
  · intro reported
    exact of_decide_eq_true (List.all_eq_true.mp parts.2 id reported)
  · intro present
    obtain ⟨event, born, rfl⟩ := List.mem_map.mp present
    exact covered_birth accepted born

/-- The sealed journal is newest first. The semantic history is in publication order. -/
def reload (journal : List (Birth α)) : List (Birth α) := journal.reverse

omit [DecidableEq α] in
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

omit [DecidableEq α] in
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

/-- The two unions are observations before and after the bucket reads.
    Equality is on full registrations, modulo order and the matching partner copy.
    The freeze and the physical media's continuity remain external. -/
def stableShipments (first last : List (Shipment α)) (settled : α → Bool) : Bool :=
  (first.all fun s => decide (s ∈ last)) &&
    (last.all fun s => decide (s ∈ first)) &&
    (first.all fun s => settled s.bucket)

theorem stable_dispatch_covered {east west : List (Shipment α)} {s : Shipment α} {object : Nat}
    (i j : Nat) (first : List (Shipment α)) (settled : α → Bool)
    (sent : object ∈ dispatch (registrations (east.take i)) (registrations (west.take j)) s)
    (closed : stableShipments first (registrations east ++ registrations west) settled = true) :
    s ∈ first ∧ settled s.bucket = true ∧ object ∈ s.destinations := by
  obtain ⟨left, _, destination⟩ := dispatched_covered i j sent
  simp only [stableShipments, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq] at closed
  have observed := closed.1.2 s (List.mem_append.mpr (Or.inl left))
  exact ⟨observed, closed.2 s observed, destination⟩

theorem same_bucket_late_capture :
    let first : Shipment Nat := ⟨7, 11, 3, [4]⟩
    let later : Shipment Nat := ⟨7, 12, 3, [4, 5]⟩
    stableShipments [first] [first, first] (fun _ => true) = true ∧
    stableShipments [first] [first, later] (fun _ => true) = false ∧
    stableShipments [first, later] [later] (fun _ => true) = false := by decide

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

/-- The sealed entry and current mount precede inspection of the winning proposal.
    Loss predecessors can need a log review without being in the writer's descendant scan. -/
def retireCovered (ledger scope members reviewed : List Nat)
    (sealedRecovery mounted : Option Nat) (replica : Bool) (winner : Archive) : Option Archive :=
  if (scope.all fun db => decide (db ∈ members)) &&
      (members.all fun db => decide (db ∈ reviewed)) &&
      decide (sealedRecovery = mounted) && decide (mounted.isSome = replica)
  then retire ledger winner else none

theorem retirement_covers_entry {ledger scope members reviewed : List Nat}
    {sealedRecovery mounted : Option Nat} {replica : Bool} {winner kept : Archive}
    (removed : retireCovered ledger scope members reviewed sealedRecovery mounted replica winner = some kept) :
    (∀ db ∈ scope, db ∈ members ∧ db ∈ reviewed) ∧
    (sealedRecovery = mounted ∧ mounted.isSome = replica) ∧
    (∀ ordinal, retiredStatus ordinal kept = decide (ordinal ∈ ledger)) := by
  unfold retireCovered at removed
  split at removed
  · rename_i admitted
    simp only [Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq] at admitted
    obtain ⟨⟨⟨claimed, logged⟩, attached⟩, copied⟩ := admitted
    exact ⟨fun db named => ⟨claimed db named, logged db (claimed db named)⟩,
      ⟨attached, copied⟩, retirement_preserves_queries removed⟩
  · contradiction

/-- Reopen both the immutable ledger window and the observed family before
    releasing the selector. A log-only review cannot pay a new member. -/
theorem current_scope_requires_discharge {ledger original current members reviewed : List Nat}
    {sealedRecovery mounted : Option Nat} {replica : Bool} {winner kept : Archive}
    (removed : retireCovered ledger (original ++ current) members reviewed
      sealedRecovery mounted replica winner = some kept) :
    (∀ db ∈ original, db ∈ members ∧ db ∈ reviewed) ∧
    (∀ db ∈ current, db ∈ members ∧ db ∈ reviewed) := by
  have paid := (retirement_covers_entry removed).1
  exact ⟨fun db h => paid db (List.mem_append.mpr (Or.inl h)),
    fun db h => paid db (List.mem_append.mpr (Or.inr h))⟩

/-- Registration lands before visibility. A stopped helper can leave a registration
without a birth. Unlink and release affect only the routing and floor indexes. -/
inductive CustodyEvent where
  | registered (parent child : Nat)
  | detached (child : Nat)
  | released (child : Nat)
  deriving DecidableEq

inductive Descends (history : List CustodyEvent) (issuer : Nat) : Nat → Prop where
  | root : Descends history issuer issuer
  | step {parent child : Nat} : Descends history issuer parent →
      CustodyEvent.registered parent child ∈ history → Descends history issuer child

/-- A page contributes only names outside both sets. Insert also collapses
repeat observations within the page sequence. -/
private def additions (known : List Nat) : List Nat → List Nat
  | [] => []
  | child :: rest =>
    if child ∈ known then additions known rest else (additions known rest).insert child

private theorem mem_additions (db : Nat) (known listed : List Nat) :
    db ∈ additions known listed ↔ db ∈ listed ∧ db ∉ known := by
  induction listed with
  | nil => simp [additions]
  | cons child rest ih =>
    by_cases old : child ∈ known
    · by_cases same : db = child
      · subst db
        simp [additions, old, ih]
      · simp [additions, old, ih, same]
    · simp only [additions, ite_eq_right old, List.mem_insert_iff, ih, List.mem_cons]
      by_cases same : db = child
      · subst db
        simp [old]
      · simp [same]

/-- The successful registration CAS inserts at the newest end once.
Detached and released identities never edit this register. -/
def registerEdge (parent : Nat) (children : List Nat) : CustodyEvent → List Nat
  | .registered owner child => if owner = parent then children.insert child else children
  | .detached _ | .released _ => children

theorem registered_mem (parent child : Nat) (history : List CustodyEvent) (initial : List Nat) :
    child ∈ history.foldl (registerEdge parent) initial ↔
      child ∈ initial ∨ CustodyEvent.registered parent child ∈ history := by
  induction history generalizing initial with
  | nil => simp
  | cons event rest ih =>
    rw [List.foldl_cons, ih]
    cases event with
    | registered owner member =>
      by_cases same : owner = parent
      · subst owner
        simp [registerEdge, List.mem_insert_iff, or_assoc, or_left_comm]
      · simp [registerEdge, same, Ne.symm same]
    | detached | released => simp [registerEdge]

/-- At the authenticated page boundary a read consumes only the next
ordered slice. The empty remainder is the sole terminal state. -/
def consumePages : List Nat → List (List Nat) → Bool
  | remaining, [] => remaining.isEmpty
  | remaining, page :: rest =>
    decide (remaining.take page.length = page) &&
      consumePages (remaining.drop page.length) rest

theorem consumed_exact {pages : List (List Nat)} {remaining : List Nat}
    (finished : consumePages remaining pages = true) : pages.flatten = remaining := by
  induction pages generalizing remaining with
  | nil => cases remaining <;> simp_all [consumePages]
  | cons page rest ih =>
    simp only [consumePages, Bool.and_eq_true, decide_eq_true_eq] at finished
    rw [List.flatten_cons, ih finished.2]
    exact (congrArg (fun xs => xs ++ remaining.drop page.length) finished.1.symm).trans
      (List.take_append_drop _ _)

theorem custody_page_controls :
    consumePages [3, 2, 1] [[3], [2, 1]] = true ∧
    consumePages [3, 2, 1] [[3]] = false ∧
    consumePages [3, 2, 1] [[3], [1, 2]] = false ∧
    consumePages [3, 2, 1] [[3], [2, 2]] = false := by decide

/-- The first head read precedes the cut and its matching generation
is reread afterwards. Equal tags imply equal contents at those endpoints. -/
def Validated (parent : Nat) (cut : List CustodyEvent) (pages : List (List Nat)) : Prop :=
  ∃ before between later : List CustodyEvent, cut = before ++ between ∧
    consumePages (before.foldl (registerEdge parent) []) pages = true ∧
    (cut ++ later).foldl (registerEdge parent) [] = before.foldl (registerEdge parent) []

theorem validated_member {parent : Nat} {cut : List CustodyEvent} {pages : List (List Nat)}
    (validated : Validated parent cut pages) (child : Nat) :
    child ∈ pages.flatten ↔ CustodyEvent.registered parent child ∈ cut := by
  obtain ⟨before, between, later, splitCut, consumed, same⟩ := validated
  rw [consumed_exact consumed]
  constructor
  · intro found
    rw [registered_mem] at found
    rw [splitCut]
    exact List.mem_append.mpr (.inl (found.resolve_left (by simp)))
  · intro edge
    rw [← same, registered_mem]
    exact .inr (List.mem_append.mpr (.inl edge))

theorem stale_leaf_refused :
    ¬ Validated 1 [.registered 1 2] [[]] := by
  intro observed
  have found := (validated_member observed 2).mpr (by simp)
  simp at found

/-- Charge the fixed read trace only under returning reads and resumed polling. -/
theorem custody_turn (reads : Nat) (pending : 0 < reads) :
    min reads 128 ≤ 128 ∧ reads - min reads 128 < reads ∧
    min reads 128 + (reads - min reads 128) = reads := by omega

/-- Each visited parent costs two head reads plus its immutable predecessors.
The common cut lies between discovery and the first validation read. -/
inductive Walk (cut : List CustodyEvent) : List Nat → List Nat → List Nat → Nat → Prop where
  | done (seen : List Nat) : Walk cut [] seen seen 0
  | visit {parent cost : Nat} {pending seen listed next scope first : List Nat}
      {more : List (List Nat)}
      (bounded : first.length ≤ 128 ∧ (∀ page ∈ more, page.length = 128))
      (contents : listed = (first :: more).flatten)
      (finished : Validated parent cut (first :: more))
      (order : next.Perm (additions (parent :: (seen ++ pending)) listed ++ pending))
      (room : next.length + seen.length + 1 ≤ 524288)
      (rest : Walk cut next (parent :: seen) scope cost) :
      Walk cut (parent :: pending) seen scope (cost + more.length + 2)

def Scanned (history later : List CustodyEvent) (issuer : Nat) (scope : List Nat) : Prop :=
  ∃ during after cost, later = during ++ after ∧ Walk (history ++ during) [issuer] [] scope cost

theorem custody_reservation {cut : List CustodyEvent} {pending seen scope : List Nat}
    {cost : Nat} (walk : Walk cut pending seen scope cost) :
    2 * pending.length ≤ cost ∧ 2 * scope.length ≤ 2 * seen.length + cost ∧
      (pending.length + seen.length ≤ 524288 → scope.length ≤ 524288) := by
  induction walk with
  | done seen => simp
  | visit _ _ _ order room _ ih =>
    have lengths := order.length_eq
    simp only [List.length_append, List.length_cons] at lengths ih ⊢
    omega

/-- After a successful fenced lookup, only an absent seal requires another
walk. The cost excludes opening the entry, key publication and marking. -/
def proposalReads (disk : LedgerStore) (position walkReads : Nat) : Nat :=
  if disk.written position then 0 else walkReads

theorem replacement_custody_reads (disk : LedgerStore) (position : Nat) (cut : PublicationCut) :
    let stopped := interrupt disk position cut
    ((∀ cost, proposalReads stopped position cost = 0) ↔
      disk.written position = true ∨ cut ≠ .beforeEntry) ∧
    masks (interrupt stopped position .marked).mark position := by
  refine ⟨?_, (recovery_after_a_stop_before_the_mark_raises_it disk position cut).2.2⟩
  constructor
  · intro allZero
    have one := allZero 1
    cases cut <;> cases h : disk.written position <;>
      simp [proposalReads, interrupt, recordOwed, h] at one ⊢
  · intro sealedEntry cost
    cases cut <;> cases h : disk.written position <;>
      simp [proposalReads, interrupt, recordOwed, h] at sealedEntry ⊢

theorem unsealed_custody_reads (disk : LedgerStore) (position : Nat)
    (absent : disk.written position = false)
    {history : List CustodyEvent} {issuer cost : Nat} {scope : List Nat}
    (walk : Walk history [issuer] [] scope cost) :
    2 * scope.length ≤ proposalReads disk position cost := by
  simpa [proposalReads, absent] using (custody_reservation walk).2.1

/-- A child stamp starts below this visit, even if a different parent
already reached the child. Pending-to-observed transfer keeps the stamp. -/
def stampChild (visit child stamp edge : Nat) : Nat :=
  if edge = child then visit else stamp

theorem custody_stamp_exact (visit child stamp : Nat) (earlier : stamp < visit)
    (edges : List Nat) :
    edges.foldl (stampChild visit child) stamp = visit ↔ child ∈ edges := by
  have stamped (xs : List Nat) : xs.foldl (stampChild visit child) visit = visit := by
    induction xs with
    | nil => rfl
    | cons edge rest ih =>
      rw [List.foldl_cons, show stampChild visit child visit edge = visit by simp [stampChild]]
      exact ih
  induction edges with
  | nil => simp [Nat.ne_of_lt earlier]
  | cons edge rest ih =>
    rw [List.foldl_cons, List.mem_cons]
    by_cases same : edge = child
    · subst edge
      rw [show stampChild visit child stamp child = visit by simp [stampChild], stamped]
      simp
    · rw [show stampChild visit child stamp edge = stamp by simp [stampChild, same]]
      simpa [Ne.symm same] using ih

/-- A batch counts only reads which actually returned. Restarting a
different walk cannot carry a batch across the generation boundary. -/
def remainingReads (reads : Nat) : Nat → Nat
  | 0 => reads
  | turns + 1 =>
    let left := remainingReads reads turns
    left - min left 128

theorem custody_resume {cut : List CustodyEvent} {issuer cost : Nat} {scope : List Nat}
    (walk : Walk cut [issuer] [] scope cost) (turns : Nat) :
    (remainingReads cost turns = 0 ↔ cost ≤ 128 * turns) ∧
    (128 * turns < 2 * scope.length → remainingReads cost turns ≠ 0) := by
  have exactCost : remainingReads cost turns = cost - 128 * turns := by
    induction turns with
    | zero => simp [remainingReads]
    | succ turns ih =>
      simp only [remainingReads, ih, Nat.mul_succ]
      omega
  have lower := (custody_reservation walk).2.1
  simp only [List.length_nil] at lower
  omega

private theorem listed_iff {cut : List CustodyEvent} {parent : Nat} {listed : List Nat}
    {pages : List (List Nat)} (contents : listed = pages.flatten)
    (finished : Validated parent cut pages) (child : Nat) :
    child ∈ listed ↔ CustodyEvent.registered parent child ∈ cut := by
  rw [contents]
  exact validated_member finished child

private theorem additions_unique (known listed : List Nat) : (additions known listed).Nodup := by
  induction listed with
  | nil => exact List.nodup_nil
  | cons child rest ih =>
    by_cases old : child ∈ known
    · simpa only [additions, ite_eq_left old] using ih
    rw [additions, ite_eq_right old]
    by_cases repeatName : child ∈ additions known rest
    · rwa [List.insert_of_mem repeatName]
    · rw [List.insert_of_not_mem repeatName, List.nodup_cons]
      exact ⟨repeatName, ih⟩

private theorem walk_unique {cut : List CustodyEvent} {pending seen scope : List Nat}
    {cost : Nat} (walk : Walk cut pending seen scope cost)
    (queue : pending.Nodup) (visited : seen.Nodup)
    (apart : ∀ db ∈ pending, db ∉ seen) : scope.Nodup := by
  induction walk with
  | done => exact visited
  | @visit parent cost pending seen listed next scope first more bounded contents finished order room rest ih =>
    obtain ⟨absent, tail⟩ := List.nodup_cons.mp queue
    apply ih
    · apply order.nodup_iff.mpr
      refine List.pairwise_append.mpr ⟨additions_unique _ _, tail, ?_⟩
      intro a fresh b waiting eq
      subst b
      exact ((mem_additions _ _ _).mp fresh).2
        (List.mem_cons_of_mem _ (List.mem_append.mpr (.inr waiting)))
    · exact List.nodup_cons.mpr ⟨apart parent (by simp), visited⟩
    · intro db h prior
      rcases List.mem_append.mp (order.mem_iff.mp h) with fresh | waiting
      · apply ((mem_additions _ _ _).mp fresh).2
        rcases List.mem_cons.mp prior with same | old
        · exact List.mem_cons.mpr (.inl same)
        · exact List.mem_cons_of_mem _ (List.mem_append.mpr (.inl old))
      · rcases List.mem_cons.mp prior with same | old
        · exact absent (same ▸ waiting)
        · exact apart db (List.mem_cons_of_mem _ waiting) old

theorem custody_unique {history later : List CustodyEvent} {issuer : Nat} {scope : List Nat}
    (scan : Scanned history later issuer scope) : scope.Nodup := by
  obtain ⟨_, _, _, _, walk⟩ := scan
  exact walk_unique walk (by simp) (by simp) (by simp)

private theorem walk_closed {history : List CustodyEvent} {pending seen scope : List Nat}
    {cost : Nat} (walk : Walk history pending seen scope cost) :
    (∀ db ∈ pending, db ∈ scope) ∧ (∀ db ∈ seen, db ∈ scope) ∧
    (∀ parent ∈ scope, parent ∈ seen ∨
      ∀ child, CustodyEvent.registered parent child ∈ history → child ∈ scope) := by
  induction walk with
  | done seen => exact ⟨by simp, fun _ h => h, fun _ h => Or.inl h⟩
  | @visit parent cost pending seen listed next scope first more bounded contents finished order room rest ih =>
    obtain ⟨queued, visited, closed⟩ := ih
    have waiting : ∀ db ∈ pending, db ∈ scope :=
      fun db h => queued db (order.mem_iff.mpr (List.mem_append.mpr (.inr h)))
    refine ⟨?_, fun db h => visited db (List.mem_cons_of_mem _ h), ?_⟩
    · intro db h
      rcases List.mem_cons.mp h with rfl | tail
      · exact visited _ (by simp)
      · exact waiting db tail
    · intro db h
      rcases closed db h with prior | complete
      · rcases List.mem_cons.mp prior with eq | prior
        · subst db
          right
          intro child edge
          by_cases known : child ∈ parent :: (seen ++ pending)
          · simp only [List.mem_cons, List.mem_append] at known
            rcases known with same | old | queuedAlready
            · exact visited child (List.mem_cons.mpr (.inl same))
            · exact visited child (List.mem_cons_of_mem _ old)
            · exact waiting child queuedAlready
          · exact queued child (order.mem_iff.mpr (List.mem_append.mpr
              (.inl ((mem_additions _ _ _).mpr ⟨(listed_iff contents finished child).mpr edge, known⟩))))
        · exact Or.inl prior
      · exact Or.inr complete

private theorem walk_sound {cut : List CustodyEvent} {pending seen scope : List Nat}
    {issuer cost : Nat} (walk : Walk cut pending seen scope cost)
    (reachable : ∀ db ∈ pending, Descends cut issuer db)
    (prior : ∀ db ∈ seen, Descends cut issuer db) :
    ∀ db ∈ scope, Descends cut issuer db := by
  induction walk with
  | done => exact prior
  | @visit parent cost pending seen listed next scope first more bounded contents finished order room rest ih =>
    have here := reachable parent (by simp)
    apply ih
    · intro db h
      rcases List.mem_append.mp (order.mem_iff.mp h) with fresh | waiting
      · exact Descends.step here ((listed_iff contents finished db).mp ((mem_additions _ _ _).mp fresh).1)
      · exact reachable db (List.mem_cons_of_mem _ waiting)
    · intro db h
      rcases List.mem_cons.mp h with rfl | old
      · exact here
      · exact prior db old

theorem custody_interval {history later : List CustodyEvent} {issuer : Nat} {scope : List Nat}
    (scan : Scanned history later issuer scope) :
    (∀ db, Descends history issuer db → db ∈ scope) ∧
    (∀ db ∈ scope, Descends (history ++ later) issuer db) ∧ scope.length ≤ 524288 := by
  obtain ⟨during, after, cost, rfl, walk⟩ := scan
  obtain ⟨queued, _, closed⟩ := walk_closed walk
  refine ⟨?_, ?_, (custody_reservation walk).2.2 (by simp)⟩
  · intro db path
    induction path with
    | root => exact queued issuer (by simp)
    | @step parent child _ edge ih =>
      exact ((closed parent ih).resolve_left (by simp)) child (List.mem_append.mpr (.inl edge))
  · intro db member
    have path := walk_sound (issuer := issuer) walk
      (by intro x h; obtain rfl := List.mem_singleton.mp h; exact .root) (by simp) db member
    rw [← List.append_assoc]
    clear member
    induction path with
    | root => exact .root
    | step _ edge ih => exact .step ih (List.mem_append.mpr (.inl edge))

/-- Detach, release, reordered registrations and repeated late writes with the
same edge set are indistinguishable to every future descendant query. -/
theorem custody_extension {left right : List CustodyEvent}
    (same : ∀ p c, CustodyEvent.registered p c ∈ left ↔ CustodyEvent.registered p c ∈ right)
    (later : List CustodyEvent) (issuer db : Nat) :
    Descends (left ++ later) issuer db ↔ Descends (right ++ later) issuer db := by
  have edges : ∀ p c, CustodyEvent.registered p c ∈ left ++ later ↔
      CustodyEvent.registered p c ∈ right ++ later := by
    intro p c
    simp only [List.mem_append, same]
  constructor
  · intro path
    induction path with
    | root => exact .root
    | step _ edge ih => exact .step ih ((edges _ _).mp edge)
  · intro path
    induction path with
    | root => exact .root
    | step _ edge ih => exact .step ih ((edges _ _).mpr edge)

theorem stable_custody_exact {history : List CustodyEvent} {issuer : Nat} {scope : List Nat}
    (scan : Scanned history [] issuer scope) (db : Nat) :
    db ∈ scope ↔ Descends history issuer db := by
  obtain ⟨complete, sound, _⟩ := custody_interval scan
  exact ⟨fun h => by simpa using sound db h, complete db⟩

theorem custody_nonempty_control :
    Scanned [.registered 1 2, .released 2] [] 1 [2, 1] ∧
    ¬ Scanned [.registered 1 2, .released 2] [] 1 [1] := by
  constructor
  · refine ⟨[], [], 4, rfl, ?_⟩
    refine Walk.visit (first := [2]) (more := []) (cost := 2) (listed := [2]) (next := [2])
      (by simp) rfl ⟨[.registered 1 2, .released 2], [], [], rfl, by decide, rfl⟩ (.refl _) (by decide) ?_
    exact Walk.visit (first := []) (more := []) (cost := 0) (listed := []) (next := [])
      (by simp) rfl ⟨[.registered 1 2, .released 2], [], [], rfl, by decide, rfl⟩ (.refl _) (by decide) (.done _)
  · intro scan
    have found := (custody_interval scan).1 2 (.step (parent := 1) .root (by simp))
    simp at found

theorem historical_member_reviewed {history later : List CustodyEvent} {issuer child : Nat}
    {ledger scope members reviewed : List Nat} {sealedRecovery mounted : Option Nat}
    {replica : Bool} {winner kept : Archive}
    (path : Descends history issuer child) (scan : Scanned history later issuer scope)
    (removed : retireCovered ledger scope members reviewed sealedRecovery mounted replica winner = some kept) :
    child ∈ members ∧ child ∈ reviewed := by
  exact (retirement_covers_entry removed).1 child ((custody_interval scan).1 child path)

/-- The sealed proposal need only retain the identities. A subsequent
claim still owes every path registered before its own discovery, including
edges added below an already visited member after the seal. -/
theorem replacement_reviews_late_child {history during later currentEvents : List CustodyEvent}
    {issuer parent child : Nat} {ledger original current members reviewed : List Nat}
    {sealedRecovery mounted : Option Nat} {replica : Bool} {winner kept : Archive}
    (firstScan : Scanned history during issuer original) (known : parent ∈ original)
    (late : CustodyEvent.registered parent child ∈ later)
    (claim : Scanned (history ++ during ++ later) currentEvents issuer current)
    (removed : retireCovered ledger (original ++ current) members reviewed
      sealedRecovery mounted replica winner = some kept) :
    parent ∈ members ∧ parent ∈ reviewed ∧ child ∈ members ∧ child ∈ reviewed := by
  have reached := (custody_interval firstScan).2.1 parent known
  have extended : Descends (history ++ during ++ later) issuer parent := by
    clear known late
    induction reached with
    | root => exact .root
    | step _ edge ih => exact .step ih (List.mem_append.mpr (.inl edge))
  have found := (custody_interval claim).1 child (.step extended (List.mem_append.mpr (.inr late)))
  obtain ⟨prior, fresh⟩ := current_scope_requires_discharge removed
  exact ⟨(prior parent known).1, (prior parent known).2, fresh child found⟩

theorem child_survives_unlink (issuer child restored : Nat) (later : List CustodyEvent) :
    Descends ([.registered issuer child, .registered child restored,
      .detached restored, .released restored, .detached child, .released child] ++ later)
      issuer restored := by
  exact Descends.step (parent := child) (Descends.step .root (by simp)) (by simp)

/-- The order of the durable Log input matters, even when membership agrees. -/
private theorem ascending_unique {xs ys : List Nat}
    (left : xs.Pairwise (· < ·)) (right : ys.Pairwise (· < ·))
    (same : ∀ db, db ∈ xs ↔ db ∈ ys) : xs = ys := by
  induction xs generalizing ys with
  | nil =>
    cases ys with
    | nil => rfl
    | cons y ys => exact False.elim (by simpa using (same y).mpr (by simp))
  | cons x xs ih =>
    cases ys with
    | nil => exact False.elim (by simpa using (same x).mp (by simp))
    | cons y ys =>
      obtain ⟨lx, tx⟩ := List.pairwise_cons.mp left
      obtain ⟨ly, ty⟩ := List.pairwise_cons.mp right
      have heads : x = y := by
        apply Classical.byContradiction
        intro different
        have xy := lx y ((List.mem_cons.mp ((same y).mpr (by simp))).resolve_left (Ne.symm different))
        have yx := ly x ((List.mem_cons.mp ((same x).mp (by simp))).resolve_left different)
        omega
      subst y
      apply congrArg (List.cons x)
      apply ih tx ty
      intro db
      by_cases head : db = x
      · subst db
        exact ⟨fun h => False.elim (Nat.lt_irrefl _ (lx _ h)),
          fun h => False.elim (Nat.lt_irrefl _ (ly _ h))⟩
      · simpa [head] using same db

/-- Both lists exclude the issuer, whose position is fixed by the cut.
    The input keys come from the discharge map, independently of the Log sequence. -/
def extraReviews (keys tail : List Nat) : List Nat :=
  tail.filter fun db => !decide (db ∈ keys)

def reopenReviews (issuer : Nat) (keys extras : List Nat) : List Nat :=
  issuer :: List.merge keys extras (fun a b => decide (a ≤ b))

theorem published_reviews_exact {issuer : Nat} {keys tail : List Nat}
    (mapOrder : keys.Pairwise (· < ·)) (logOrder : tail.Pairwise (· < ·))
    (logged : ∀ db ∈ keys, db ∈ tail) :
    reopenReviews issuer keys (extraReviews keys tail) = issuer :: tail := by
  have selected : tail.filter (fun db => decide (db ∈ keys)) = keys := by
    apply ascending_unique (logOrder.filter _) mapOrder
    intro db
    simp only [List.mem_filter, decide_eq_true_eq]
    exact ⟨And.right, fun h => ⟨logged db h, h⟩⟩
  have partition := List.filter_append_perm (fun db => decide (db ∈ keys)) tail
  rw [selected] at partition
  let le := fun a b : Nat => decide (a ≤ b)
  have trans : ∀ a b c, le a b → le b c → le a c := by simp [le] <;> omega
  have total : ∀ a b, le a b || le b a := by simp [le] <;> omega
  unfold reopenReviews
  apply congrArg (List.cons issuer)
  exact List.Perm.eq_of_pairwise
    (fun a b _ _ ab ba => Nat.le_antisymm (of_decide_eq_true ab) (of_decide_eq_true ba))
    (List.pairwise_merge trans total _ _
      (mapOrder.imp (fun h => decide_eq_true (Nat.le_of_lt h)))
      ((logOrder.filter (fun db => !decide (db ∈ keys))).imp (fun h => decide_eq_true (Nat.le_of_lt h))))
    (logOrder.imp (fun h => decide_eq_true (Nat.le_of_lt h)))
    ((List.merge_perm_append le).trans partition)

theorem compact_retirement_reviews_history {history later : List CustodyEvent} {issuer child : Nat}
    {ledger scope keys tail : List Nat} {sealedRecovery mounted : Option Nat}
    {replica : Bool} {winner kept : Archive}
    (path : Descends history issuer child) (scan : Scanned history later issuer scope)
    (mapOrder : keys.Pairwise (· < ·)) (logOrder : tail.Pairwise (· < ·))
    (noIssuer : issuer ∉ keys)
    (removed : retireCovered ledger scope (issuer :: keys) (issuer :: tail)
      sealedRecovery mounted replica winner = some kept) :
    child ∈ issuer :: keys ∧ child ∈ reopenReviews issuer keys (extraReviews keys tail) ∧
      (∀ observe : List Nat → Nat, observe (reopenReviews issuer keys (extraReviews keys tail)) =
        observe (issuer :: tail)) := by
  have logged : ∀ db ∈ keys, db ∈ tail := by
    unfold retireCovered at removed
    split at removed
    · rename_i admitted
      simp only [Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq] at admitted
      intro db member
      have reviewed := admitted.1.1.2 db (List.mem_cons_of_mem _ member)
      exact (List.mem_cons.mp reviewed).resolve_left (fun eq => noIssuer (eq ▸ member))
    · contradiction
  rw [published_reviews_exact mapOrder logOrder logged]
  obtain ⟨paid, reviewed⟩ := historical_member_reviewed path scan removed
  exact ⟨paid, reviewed, fun _ => rfl⟩

theorem late_registration_separates_scopes :
    let winner := publish (.prepared [7])
    retireCovered [7] [1, 2] [1, 2] [1, 2, 4] none none false winner = some (.published [7]) ∧
    retireCovered [7] [1, 2, 3] [1, 2] [1, 2, 4] none none false winner = none ∧
    reopenReviews 1 [2] [] ≠ reopenReviews 1 [2] [4] ∧
    Descends [.registered 1 2, .detached 2, .released 2, .registered 2 3] 1 3 := by
  refine ⟨by simp [retireCovered, publish, retire], by simp [retireCovered], ?_, ?_⟩
  · intro same
    have lengths := congrArg List.length same
    simp [reopenReviews] at lengths
  exact Descends.step (parent := 2) (Descends.step .root (by simp)) (by simp)

theorem interrupted_scope_controls :
    let winner := publish (.prepared [7])
    retireCovered [7] [1] [1] [1, 2] none none false winner = some (.published [7]) ∧
    retireCovered [7] [1, 2] [1] [1, 2] none none false winner = none ∧
    retireCovered [7] [1] [1] [1, 2] (some 3) none false winner = none ∧
    retireCovered [7] [1] [1] [1, 2] (some 3) (some 4) true winner = none ∧
    retireCovered [7] [1] [1] [1, 2] (some 3) (some 3) false winner = none ∧
    retireCovered [7] [1] [1] [1, 2] (some 3) (some 3) true winner = some (.published [7]) := by
  simp [retireCovered, publish, retire]

end Inventory

end RTDB.Erase.Receipts
