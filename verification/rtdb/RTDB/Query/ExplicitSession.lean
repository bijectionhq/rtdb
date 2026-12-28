import Std

namespace RTDB.Query.ExplicitSession

def sliceContains (start stop identity : Nat) : Prop :=
  start ≤ identity ∧ identity ≤ stop

def readerIndex (index count : Nat) : Prop :=
  0 < count ∧ index < count

theorem ticket_indices_are_exactly_the_readers (index count : Nat) :
    index ∈ List.range count ↔ readerIndex index count := by
  rw [List.mem_range]
  unfold readerIndex
  omega

#print axioms ticket_indices_are_exactly_the_readers

theorem adjacent_slices_never_share_an_identity (start boundary stop identity : Nat)
    (left : sliceContains start boundary identity) :
    ¬ sliceContains (boundary + 1) stop identity := by
  unfold sliceContains at *
  omega

theorem the_last_identity_belongs_to_the_left_reader (start boundary stop : Nat)
    (inhabited : start ≤ boundary) :
    sliceContains start boundary boundary ∧ ¬ sliceContains (boundary + 1) stop boundary := by
  unfold sliceContains
  omega

#print axioms adjacent_slices_never_share_an_identity
#print axioms the_last_identity_belongs_to_the_left_reader

/-- Only a single page supplies a count to portal binding. -/
def portalRow : Option Nat → Prop
  | none => False
  | some rows => rows = 1

/-- A successful document decode tells whether it recognized the layout.
An error supplies no such answer. -/
def needsIngest : Option Bool → Prop
  | none => False
  | some recognized => recognized = false

theorem a_portal_cannot_bind_across_pages :
    ¬ portalRow none ∧ ¬ portalRow (some 0) ∧ portalRow (some 1) := by
  simp [portalRow]

theorem only_a_recognized_absence_permits_ingest (answer : Option Bool) :
    needsIngest answer ↔ answer = some false := by
  cases answer <;> simp [needsIngest]

#print axioms a_portal_cannot_bind_across_pages
#print axioms only_a_recognized_absence_permits_ingest

/-- An idle commit has no decision.
A writer's decision is final even for a submitted transaction. -/
def commitAccepted : Option Bool → Prop
  | none => True
  | some committed => committed = true

theorem a_successful_commit_was_idle_or_committed (decided : Option Bool) :
    commitAccepted decided ↔ decided = none ∨ decided = some true := by
  cases decided <;> simp [commitAccepted]

#print axioms a_successful_commit_was_idle_or_committed

def definitionBytes (name source zone : Nat) : Nat := 1024 + name + source + zone

def withSchema (held capacity : Nat) : Nat := held + (32 + capacity)

theorem a_search_path_charges_every_slot (capacities : List Nat) (held : Nat) :
    capacities.foldl withSchema held = held + capacities.sum + 32 * capacities.length := by
  induction capacities generalizing held with
  | nil => simp
  | cons capacity rest ih =>
      rw [List.foldl_cons, ih, List.sum_cons, List.length_cons, Nat.mul_succ]
      unfold withSchema
      omega

#print axioms a_search_path_charges_every_slot

theorem a_preparation_fits_iff_its_whole_image_fits (name source zone limit : Nat) (path : List Nat) :
    path.foldl withSchema (definitionBytes name source zone) ≤ limit ↔
      name + source + zone + path.sum + 32 * path.length + 1024 ≤ limit := by
  rw [a_search_path_charges_every_slot]
  unfold definitionBytes
  omega

#print axioms a_preparation_fits_iff_its_whole_image_fits

/-- Admission to the statement's own check precedes the asynchronous judgement. -/
def checksOwnDelivery (unguarded : Bool) : Prop := unguarded = false

theorem own_delivery_needs_a_guard_and_a_successful_check (unguarded checked : Bool) :
    (checksOwnDelivery unguarded ∧ checked = true) ↔
      (if unguarded then false else checked) = true := by
  cases unguarded <;> simp [checksOwnDelivery]

#print axioms own_delivery_needs_a_guard_and_a_successful_check

def durationAllowed (seconds nanos : Int) : Prop :=
  0 ≤ seconds ∧ 0 ≤ nanos ∧ nanos ≤ 999999999

def timeoutEnabled (seconds nanos : Nat) : Prop :=
  0 < seconds * 1000000000 + nanos

def sqlTimeout : Nat → Option Nat
  | 0 => none
  | n + 1 => some (n + 1)

theorem a_wire_duration_needs_no_carry (seconds nanos : Int)
    (allowed : durationAllowed seconds nanos) :
    0 ≤ seconds * 1000000000 ∧ seconds * 1000000000 ≤ seconds * 1000000000 + nanos ∧
    seconds * 1000000000 + nanos < (seconds + 1) * 1000000000 := by
  unfold durationAllowed at allowed
  omega

theorem only_zero_disables_a_timeout (seconds nanos : Nat) :
    ¬ timeoutEnabled seconds nanos ↔ seconds = 0 ∧ nanos = 0 := by
  unfold timeoutEnabled
  omega

theorem a_whole_microsecond_limit_survives_conversion (seconds micros : Nat) :
    sqlTimeout (seconds * 1000000 + micros) ≠ none ↔ timeoutEnabled seconds (micros * 1000) := by
  have factor : seconds * 1000000000 + micros * 1000 = (seconds * 1000000 + micros) * 1000 := by
    rw [Nat.add_mul, Nat.mul_assoc]
  unfold timeoutEnabled
  rw [factor]
  cases seconds * 1000000 + micros <;> simp [sqlTimeout]

#print axioms a_wire_duration_needs_no_carry
#print axioms only_zero_disables_a_timeout
#print axioms a_whole_microsecond_limit_survives_conversion

def settingValue : Bool → Bool → Option Bool
  | true, _ => some true
  | false, true => some false
  | false, false => none

def settingAgrees (read : Option Bool) (wanted : Bool) : Prop :=
  ∃ value, read = some value ∧ value = wanted

theorem a_fixed_setting_needs_the_requested_word (yes no wanted : Bool) :
    settingAgrees (settingValue yes no) wanted ↔
      (wanted = true ∧ yes = true) ∨ (wanted = false ∧ yes = false ∧ no = true) := by
  cases yes <;> cases no <;> cases wanted <;> simp [settingAgrees, settingValue]

#print axioms a_fixed_setting_needs_the_requested_word

inductive Access where
  | unspecified
  | readOnly
  | readWrite

/-- The basis that the writes of a transaction are staged over. An optimistic one may miss a commit of another writer. -/
inductive Hold (Basis : Type) where
  | unopened
  | optimistic (basis : Basis)
  | confirmed (basis : Basis) (shown : Bool)

/-- The basis of a write: its first one, or a confirmed one at which the writes were staged again. -/
def Hold.opened : Hold Basis → Basis → Bool → Hold Basis
  | .confirmed held shown, _, _ => .confirmed held shown
  | .optimistic held, basis, isConfirmed => if isConfirmed then .confirmed basis false else .optimistic held
  | .unopened, basis, isConfirmed => if isConfirmed then .confirmed basis false else .optimistic basis

/-- The basis at which a client sees rows, if `fresh` is a confirmed one. -/
def Hold.basisAt : Hold Basis → Basis → Basis
  | .confirmed held _, _ => held
  | .optimistic _, fresh => fresh
  | .unopened, fresh => fresh

/-- The basis that a commit must be judged at, because a client saw rows of it. -/
def Hold.kept : Hold Basis → Option Basis
  | .confirmed held true => some held
  | .confirmed _ false => none
  | .optimistic _ => none
  | .unopened => none

inductive Phase (Basis Op : Type) where
  | pending (readOnly : Bool)
  | reading (basis : Basis)
  | writing (operations : List Op) (hold : Hold Basis)

/-- A session and its explicit transaction. A statement outside one is not modelled, so `idle` refuses it. -/
inductive Session (Basis Op : Type) where
  | idle
  | active (phase : Phase Basis Op) (failed : Bool)
  | closed

inductive Command (Basis Op : Type) where
  | start (access : Access)
  | query (freshBasis : Basis)
  /-- A write whose rows the client does not ask for. -/
  | dml (operation : Op) (basis : Basis) (confirmed : Bool)
  /-- A write that answers the rows it wrote. -/
  | returning (operation : Op) (freshBasis : Basis)
  | fail
  | commit
  | rollback
  | close

inductive Outcome (Basis Op : Type) where
  | done
  | refused
  | read (basis : Basis)
  | submit (operations : List Op) (keptBasis : Option Basis)

def initialPhase : Access → Phase Basis Op
  | .unspecified => .pending false
  | .readOnly => .pending true
  | .readWrite => .writing [] .unopened

def step : Session Basis Op → Command Basis Op → Session Basis Op × Outcome Basis Op
  | _, .close => (.closed, .done)
  | .closed, _ => (.closed, .refused)
  | _, .rollback => (.idle, .done)
  | .idle, .start access => (.active (initialPhase access) false, .done)
  | .idle, .commit => (.idle, .done)
  | .active phase _, .fail => (.active phase true, .done)
  | .active phase true, _ => (.active phase true, .refused)
  | .active (.pending _) false, .query basis => (.active (.reading basis) false, .read basis)
  | .active (.reading pinned) false, .query _ => (.active (.reading pinned) false, .read pinned)
  | .active (.writing buffered hold) false, .query fresh =>
      (.active (.writing buffered (.confirmed (hold.basisAt fresh) true)) false, .read (hold.basisAt fresh))
  | .active (.pending false) false, .dml op basis confirmed =>
      (.active (.writing [op] (Hold.unopened.opened basis confirmed)) false, .done)
  | .active (.writing buffered hold) false, .dml op basis confirmed =>
      (.active (.writing (buffered ++ [op]) (hold.opened basis confirmed)) false, .done)
  | .active (.pending false) false, .returning op fresh =>
      (.active (.writing [op] (.confirmed fresh true)) false, .read fresh)
  | .active (.writing buffered hold) false, .returning op fresh =>
      (.active (.writing (buffered ++ [op]) (.confirmed (hold.basisAt fresh) true)) false, .read (hold.basisAt fresh))
  | .active (.writing buffered hold) false, .commit => (.idle, .submit buffered hold.kept)
  | .active _ false, .commit => (.idle, .done)
  | session, _ => (session, .refused)

def run (session : Session Basis Op) (commands : List (Command Basis Op)) : Session Basis Op :=
  commands.foldl (fun state cmd => (step state cmd).1) session

inductive KeepsOpen : Command Basis Op → Prop
  | start (access : Access) : KeepsOpen (.start access)
  | query (basis : Basis) : KeepsOpen (.query basis)
  | dml (op : Op) (basis : Basis) (confirmed : Bool) : KeepsOpen (.dml op basis confirmed)
  | returning (op : Op) (basis : Basis) : KeepsOpen (.returning op basis)
  | fail : KeepsOpen .fail

theorem first_query_resolves_pending_and_returns_the_captured_basis (readOnly : Bool) (basis : Basis) :
    step (.active (.pending readOnly) false : Session Basis Op) (.query basis) =
      (.active (.reading basis) false, .read basis) := by
  cases readOnly <;> rfl

theorem first_dml_resolves_only_an_unspecified_pending_transaction (op : Op) (basis : Basis) (confirmed : Bool) :
    step (.active (.pending false) false : Session Basis Op) (.dml op basis confirmed) =
      (.active (.writing [op] (Hold.unopened.opened basis confirmed)) false, .done) ∧
    step (.active (.pending true) false : Session Basis Op) (.dml op basis confirmed) =
      (.active (.pending true) false, .refused) := by
  exact ⟨rfl, rfl⟩

theorem a_later_query_observes_the_pinned_basis (pinned fresh : Basis) :
    step (.active (.reading pinned) false : Session Basis Op) (.query fresh) =
      (.active (.reading pinned) false, .read pinned) := rfl

theorem pin_persists_through_every_nonterminal_sequence (pinned : Basis) (failed : Bool)
    (commands : List (Command Basis Op)) (inScope : ∀ cmd ∈ commands, KeepsOpen cmd) :
    ∃ finalFailure, run (.active (.reading pinned) failed) commands =
      .active (.reading pinned) finalFailure := by
  induction commands generalizing failed with
  | nil => exact ⟨failed, rfl⟩
  | cons cmd rest ih =>
    have continuation := fun later present => inScope later (List.mem_cons_of_mem cmd present)
    change ∃ finalFailure, run (step (.active (.reading pinned) failed) cmd).1 rest =
      .active (.reading pinned) finalFailure
    have keeps := inScope cmd List.mem_cons_self
    cases keeps <;> cases failed <;> exact ih _ continuation

/-- A read inside a writing transaction leaves its writes and answers at a confirmed basis: the one it has, or a fresh one
in place of an optimistic one. -/
theorem a_query_in_a_writing_transaction_keeps_its_writes (buffered : List Op) (held fresh : Basis) (shown : Bool) :
    step (.active (.writing buffered (.confirmed held shown)) false : Session Basis Op) (.query fresh) =
      (.active (.writing buffered (.confirmed held true)) false, .read held) ∧
    step (.active (.writing buffered (.optimistic held)) false : Session Basis Op) (.query fresh) =
      (.active (.writing buffered (.confirmed fresh true)) false, .read fresh) := by
  exact ⟨rfl, rfl⟩

/-- Once a client saw rows of a writing transaction, no statement moves its basis. -/
theorem a_shown_basis_persists_through_every_nonterminal_sequence (basis : Basis) (buffered : List Op) (failed : Bool)
    (commands : List (Command Basis Op)) (inScope : ∀ cmd ∈ commands, KeepsOpen cmd) :
    ∃ operations finalFailure, run (.active (.writing buffered (.confirmed basis true)) failed) commands =
      .active (.writing operations (.confirmed basis true)) finalFailure := by
  induction commands generalizing buffered failed with
  | nil => exact ⟨buffered, failed, rfl⟩
  | cons cmd rest ih =>
    have continuation := fun later present => inScope later (List.mem_cons_of_mem cmd present)
    change ∃ operations finalFailure, run (step (.active (.writing buffered (.confirmed basis true)) failed) cmd).1 rest =
      .active (.writing operations (.confirmed basis true)) finalFailure
    have keeps := inScope cmd List.mem_cons_self
    cases keeps <;> cases failed <;> exact ih _ _ continuation

/-- The commit after such a read names the basis that the client saw. -/
theorem the_commit_keeps_the_basis_that_was_shown (buffered : List Op) (basis : Basis) :
    step (.active (.writing buffered (.confirmed basis true)) false : Session Basis Op) .commit =
      (.idle, .submit buffered (some basis)) := rfl

theorem admitted_dml_preserves_complete_operation_order (buffered operations : List Op) (hold : Hold Basis)
    (basis : Basis) (confirmed : Bool) :
    ∃ finalHold, run (.active (.writing buffered hold) false : Session Basis Op)
        (operations.map fun op => Command.dml op basis confirmed) =
      .active (.writing (buffered ++ operations) finalHold) false := by
  induction operations generalizing buffered hold with
  | nil => exact ⟨hold, by simp [run]⟩
  | cons first rest ih =>
    obtain ⟨finalHold, same⟩ := ih (buffered ++ [first]) (hold.opened basis confirmed)
    refine ⟨finalHold, ?_⟩
    change run (.active (.writing (buffered ++ [first]) (hold.opened basis confirmed)) false)
      (rest.map fun op => Command.dml op basis confirmed) = _
    rw [same]
    simp [List.append_assoc]

theorem writing_commit_submits_the_buffer_once (buffered : List Op) (hold : Hold Basis) :
    step (.active (.writing buffered hold) false : Session Basis Op) .commit =
      (.idle, .submit buffered hold.kept) ∧
    step (.idle : Session Basis Op) .commit = (.idle, .done) := by
  exact ⟨rfl, rfl⟩

theorem rollback_and_close_discard_the_buffer_without_submission (buffered : List Op) (hold : Hold Basis)
    (failed : Bool) :
    step (.active (.writing buffered hold) failed : Session Basis Op) .rollback = (.idle, .done) ∧
    step (.active (.writing buffered hold) failed : Session Basis Op) .close = (.closed, .done) := by
  exact ⟨rfl, rfl⟩

theorem failed_transactions_reject_queries_dml_and_commit (phase : Phase Basis Op) (fresh : Basis) (op : Op)
    (confirmed : Bool) :
    step (.active phase true) (.query fresh) = (.active phase true, .refused) ∧
    step (.active phase true) (.dml op fresh confirmed) = (.active phase true, .refused) ∧
    step (.active phase true) (.returning op fresh) = (.active phase true, .refused) ∧
    step (.active phase true) .commit = (.active phase true, .refused) := by
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem a_closed_session_remains_closed (commands : List (Command Basis Op)) :
    run .closed commands = .closed := by
  induction commands with
  | nil => rfl
  | cons command rest ih =>
    cases command <;> exact ih

/-! What production decides from: how far the transaction has fixed its basis
(`session/src/txn/basis.rs`, link area `transaction_basis`). -/

inductive Stands where
  | idle
  | undeclared
  | declared
  | pinned
  | unopened (keyed : Bool)
  | staged (confirmed : Bool)
  | failed

inductive ReadAt where
  | refused
  | kept
  | fixed
  | once
  | staged

inductive Confirm where
  | openFresh
  | reopen
  | goesOn

inductive Stage where
  | begins
  | continues
  | readOnly

/-- A change of a transaction's characteristics. -/
inductive Declares where
  | zone
  | readOnly
  | readWrite (keyed : Bool)

/-- Whether a transaction takes such a change. -/
inductive Shape where
  | outside
  | fixed
  | lateKey
  | dropsKey
  | takes

/-- A failure may depend on the basis, whereas a stop such as cancellation survives a fresh read. -/
inductive Resolution where
  | writes
  | empty
  | failed
  | stopped

inductive BatchAnswer where
  | resolved (empty : Bool)
  | failure (stopped : Bool)

/-- Beginning a statement clears the last refusal.
On a refusal the watch can stop only work still held by the session. -/
def watchStopped (previous : Bool) : Option Bool → Bool
  | none => false
  | some ownsWork => previous || ownsWork

def keptRefusal (heldStop : Option Bool) : Prop :=
  ∃ stopped, heldStop = some stopped ∧ stopped = true

theorem writer_handoff_shields_the_statement :
    watchStopped false (some false) = false ∧ ¬ keptRefusal none := by
  simp [watchStopped, keptRefusal]

theorem beginning_forgets_the_previous_refusal (previous : Bool) :
    ¬ keptRefusal (some (watchStopped previous none)) := by
  simp [watchStopped, keptRefusal]

inductive ReadLoss where
  | missing
  | staleMask
  | keyLost
  | damaged
  | unrelated

def codedLoss : Bool → Bool → ReadLoss
  | true, _ => .staleMask
  | false, true => .missing
  | false, false => .unrelated

def examinesFile : ReadLoss → Bool
  | .missing | .unrelated => false
  | _ => true

inductive ReadSnapshot where
  | renewable
  | pinned

def readSnapshot : Bool → ReadSnapshot
  | false => .renewable
  | true => .pinned

/-- After delivery a key still needed by the newest root is a file failure.
A stop from the watch takes priority over that diagnosis. -/
def needsTransaction : ReadSnapshot → Bool → ReadLoss → Bool
  | .renewable, _, _ => false
  | .pinned, true, _ => true
  | .pinned, false, .missing => true
  | .pinned, false, .staleMask => true
  | .pinned, false, _ => false

theorem a_renewable_read_never_requires_a_new_transaction (stopped : Bool) (loss : ReadLoss) :
    needsTransaction (readSnapshot false) stopped loss = false := rfl

theorem a_lost_key_requires_a_new_transaction_only_after_a_stop (stopped : Bool) :
    examinesFile .keyLost = true ∧ needsTransaction (readSnapshot true) stopped .keyLost = stopped := by
  cases stopped <;> exact ⟨rfl, rfl⟩

theorem either_stale_evidence_invalidates_a_pinned_read (erased collected : Bool) :
    needsTransaction (readSnapshot true) false (codedLoss erased collected) = (erased || collected) ∧
      examinesFile (codedLoss erased collected) = erased := by
  cases erased <;> cases collected <;> exact ⟨rfl, rfl⟩

def fileAtRoot (head database : Nat) (file : F) : Option F :=
  if database = head then some file else none

inductive FileEvidence where
  | unasked
  | retained
  | replaced
  | unknown

def fileEvidence : Except E Bool → FileEvidence
  | .error _ => .unknown
  | .ok true => .retained
  | .ok false => .replaced

inductive FileReport where
  | original
  | retry
  | unsettled

def fileReport : Bool → FileEvidence → FileReport
  | true, _ => .retry
  | false, .replaced => .retry
  | false, .unknown => .unsettled
  | false, _ => .original

theorem only_the_files_own_database_may_answer (head database : Nat) (file : F) :
    fileAtRoot head database file = some file ↔ head = database := by
  by_cases same : database = head
  · simp [fileAtRoot, same]
  · simp [fileAtRoot, same, Ne.symm same]

theorem an_unanswered_file_probe_never_makes_the_loss_final (failure : E) (gone : Bool) :
    fileReport gone (fileEvidence (.error failure)) ≠ .original := by
  cases gone <;> simp [fileReport, fileEvidence]

theorem a_missing_guard_preserves_the_original_diagnosis (gone : Bool) :
    fileReport gone .unasked = fileReport gone .retained := by
  cases gone <;> rfl

def stagedStop : Bool → Bool → Bool → Bool
  | false, false, false => false
  | _, _, _ => true

def resolutionOf : BatchAnswer → Resolution
  | .resolved empty => if empty then .empty else .writes
  | .failure stopped => if stopped then .stopped else .failed

inductive Judgment where
  | kept
  | fresh

inductive Failure where
  | reported
  | lostSnapshot

inductive Request where
  | finish
  | commit
  | inspect
  | work

inductive Reply where
  | accepted
  | overtaken
  | aborted

/-- Ending clears a failed transaction.
Asking to keep the work is a separate request, even on the same COMMIT. -/
def replyTo : Option Failure → Request → Reply
  | none, _ => .accepted
  | _, .finish => .accepted
  | some .lostSnapshot, _ => .overtaken
  | some .reported, .inspect => .accepted
  | some .reported, _ => .aborted

inductive ZoneTarget where
  | session
  | transaction
  | fixed

def zoneTarget : Stands → ZoneTarget
  | .idle => .session
  | .staged _ => .fixed
  | _ => .transaction

def snapshotDatabase (observed expected : Vector UInt8 16) : Prop := observed = expected

def snapshotMatches (admitted : Option (Vector UInt8 16 × Nat × Vector UInt8 32))
    (database : Vector UInt8 16) (position : Nat) (history : Vector UInt8 32) : Prop :=
  match admitted with
  | none => False
  | some (held, atPosition, holder) =>
      snapshotDatabase held database ∧ atPosition = position ∧ holder = history

def rejectsSnapshot (restored matchesRead : Bool) : Prop :=
  restored = true ∧ matchesRead = false

def issuesSnapshot (session unrestricted captured keys : Bool) : Prop :=
  captured = true ∧ keys = true ∧ session = true ∧ unrestricted = true

theorem a_restored_snapshot_requires_the_same_committed_read
    (admitted : Option (Vector UInt8 16 × Nat × Vector UInt8 32))
    (database : Vector UInt8 16) (position : Nat) (history : Vector UInt8 32)
    (matchesRead : Bool) (checked : matchesRead = true ↔ snapshotMatches admitted database position history) :
    ¬ rejectsSnapshot true matchesRead ↔ admitted = some (database, position, history) := by
  have required : ¬ rejectsSnapshot true matchesRead ↔ matchesRead = true := by
    cases matchesRead <;> simp [rejectsSnapshot]
  rw [required, checked]
  rcases admitted with _ | ⟨held, atPosition, holder⟩ <;>
    simp [snapshotMatches, snapshotDatabase]

theorem only_an_unrestricted_session_with_a_capture_and_keys_issues_a_token
    (session unrestricted captured keys : Bool) :
    issuesSnapshot session unrestricted captured keys ↔
      (session && unrestricted && captured && keys) = true := by
  cases session <;> cases unrestricted <;> cases captured <;> cases keys <;> simp [issuesSnapshot]

#print axioms a_restored_snapshot_requires_the_same_committed_read
#print axioms only_an_unrestricted_session_with_a_capture_and_keys_issues_a_token

inductive AwaitVisibility where
  | absent
  | hidden
  | readable

def awaitVisibility : Bool → Bool → Bool → AwaitVisibility
  | false, _, _ => .absent
  | true, true, _ | true, false, true => .readable
  | true, false, false => .hidden

def awaitedPosition : AwaitVisibility → Option Int → Option Int
  | .readable, highest => highest
  | .absent, _ | .hidden, _ => none

def releasesFloor (undone : Bool) (refused : Option Nat) (held : Nat) : Prop :=
  undone = true ∧ refused = some held

theorem an_await_token_cannot_disclose_an_unreadable_database (present : Bool) (highest : Option Int) :
    awaitedPosition (awaitVisibility present false false) highest = none := by
  cases present <;> rfl

theorem an_authorized_await_token_keeps_the_signed_position (same authorized : Bool)
    (canRead : same = true ∨ authorized = true) (highest : Option Int) :
    awaitedPosition (awaitVisibility true same authorized) highest = highest := by
  cases same <;> cases authorized <;> simp_all [awaitedPosition, awaitVisibility]

theorem another_refused_snapshot_cannot_drop_the_session_floor (undone : Bool) (refused : Option Nat)
    (held : Nat) (other : refused ≠ some held) : ¬ releasesFloor undone refused held := by
  exact fun release => other release.2

#print axioms an_await_token_cannot_disclose_an_unreadable_database
#print axioms an_authorized_await_token_keeps_the_signed_position
#print axioms another_refused_snapshot_cannot_drop_the_session_floor

inductive TokenRequest where
  | absent
  | clear
  | redeem

inductive TokenDecision where
  | keep
  | replace
  | refuse

def tokenRequest : Option Bool → TokenRequest
  | none => .absent
  | some false => .clear
  | some true => .redeem

/-- A statement can replace the snapshot only before admission and outside a write capture. -/
def tokenBefore : TokenRequest → Bool → TokenDecision
  | .absent, _ => .keep
  | _, true => .refuse
  | _, false => .replace

def tokenAfter : TokenRequest → Bool → TokenDecision
  | .absent, _ => .keep
  | .clear, _ => .replace
  | .redeem, true => .keep
  | .redeem, false => .refuse

/-- At execution, no answer means the named token was never redeemed for this read. -/
def clearAtExecution (named : Option Bool) (held : Bool) : Option Bool :=
  match tokenAfter (tokenRequest named) held with
  | .refuse => none
  | .replace => some true
  | .keep => some false

theorem a_write_capture_rejects_both_kinds_of_replacement (present : Bool) :
    tokenBefore (tokenRequest (some present)) true = .refuse := by
  cases present <;> rfl

theorem only_a_null_setting_clears_the_token (named : Option Bool) (held : Bool) :
    clearAtExecution named held = some true ↔ named = some false := by
  rcases named with _ | ⟨_ | _⟩ <;> cases held <;> simp [clearAtExecution, tokenAfter, tokenRequest]

theorem a_named_token_must_already_be_held (held : Bool) :
    clearAtExecution (some true) held = some false ↔ held = true := by
  cases held <;> simp [clearAtExecution, tokenAfter, tokenRequest]

inductive ReadSource where
  | namedCut
  | atTime
  | newest

def readSource : Bool → Bool → Bool → ReadSource
  | true, _, _ => .namedCut
  | false, false, false => .newest
  | false, _, _ => .atTime

def opensConfirmed : Bool → Bool → Bool
  | true, _ => true
  | false, draws => draws

inductive AttemptOrigin where
  | staged
  | fresh (draws : Bool)

inductive ReadMode where
  | optimistic
  | linearizable

def freshMode : AttemptOrigin → ReadMode
  | .staged => .linearizable
  | .fresh draws => if opensConfirmed false draws then .linearizable else .optimistic

def shownAfterReturning : Bool → Bool → Bool
  | _, true => true
  | shown, false => shown

def basisSettled : Bool → Bool → Bool
  | _, true => true
  | confirmed, false => confirmed

def judgedAt : Bool → Resolution → Judgment
  | false, .empty => .fresh
  | false, .failed => .fresh
  | _, _ => .kept

def mayResolveAgain (shown : Bool) : Bool := !shown

inductive StatusProbe where
  | skip
  | first
  | repeatLookup

/-- Only the first lookup of a client key adds doubt about a call before this one. -/
def statusProbe : Bool → Nat → StatusProbe
  | false, _ => .skip
  | true, 0 => .first
  | true, _ + 1 => .repeatLookup

inductive ReceiptAction where
  | answer
  | refuse
  | retry

def afterReceipt : Bool → Bool → ReceiptAction
  | false, _ => .answer
  | true, false => .refuse
  | true, true => .retry

theorem only_an_unseen_conflict_retries (conflicted shown : Bool) :
    afterReceipt conflicted (mayResolveAgain shown) = .retry ↔ conflicted = true ∧ shown = false := by
  cases conflicted <;> cases shown <;> simp [afterReceipt, mayResolveAgain]

/-- Without a binding service only the home slot exists.
When the service is silent, a receipt must come from the named birth itself. -/
def homeOnly (anchored : Bool) : Prop := anchored = false

def receiptBirth (recorded named : Vector UInt8 16) : Prop := recorded = named

theorem a_missing_binding_cannot_authorize_another_place
    (recorded named : Vector UInt8 16) (inherited : recorded ≠ named) :
    ¬ homeOnly true ∧ ¬ receiptBirth recorded named := by
  simp [homeOnly, receiptBirth, inherited]

#print axioms a_missing_binding_cannot_authorize_another_place

inductive OriginalBirth where
  | live
  | ended
  | lost

inductive ReceiptHistory where
  | soFar
  | whole
  | survived

inductive ReboundKey where
  | released
  | pending
  | historyLost
  | unknown

/-- A successor can report only the surviving history, even if it has passed the first claim. -/
def historyAt (original : OriginalBirth) (position firstClaim : Nat) : Option ReceiptHistory :=
  match original with
  | .live => if firstClaim ≤ position then some .soFar else none
  | .ended => if firstClaim ≤ position then some .whole else none
  | .lost => some .survived

def keyAfterMiss : Option ReceiptHistory → ReboundKey
  | some .whole => .released
  | some .soFar => .pending
  | some .survived => .historyLost
  | none => .unknown

/-- `keyed` says whether a writing transaction was declared with a retry key. No other phase has one. -/
def standing (keyed : Bool) : Phase Basis Op → Bool → Stands
  | _, true => .failed
  | .pending false, false => .undeclared
  | .pending true, false => .declared
  | .reading _, false => .pinned
  | .writing _ .unopened, false => .unopened keyed
  | .writing _ (.optimistic _), false => .staged false
  | .writing _ (.confirmed _ _), false => .staged true

/-- Where a read answers from. Outside a transaction only a session without auto-commit keeps the basis. -/
def readsAt : Stands → Bool → ReadAt
  | .failed, _ => .refused
  | .pinned, _ => .kept
  | .unopened _, _ => .staged
  | .staged _, _ => .staged
  | .undeclared, _ => .fixed
  | .declared, _ => .fixed
  | .idle, autoCommit => if autoCommit then .once else .fixed

/-- What a writing transaction does before a client sees a row of it. -/
def confirms : Stands → Confirm
  | .unopened _ => .openFresh
  | .staged false => .reopen
  | .staged true => .goesOn
  | .idle => .goesOn
  | .undeclared => .goesOn
  | .declared => .goesOn
  | .pinned => .goesOn
  | .failed => .goesOn

/-- Whether a transaction takes a write. -/
def stages : Stands → Stage
  | .idle => .begins
  | .undeclared => .begins
  | .unopened _ => .continues
  | .staged _ => .continues
  | .declared => .readOnly
  | .pinned => .readOnly
  | .failed => .readOnly

/-- The answer to a change after the first statement. -/
def fixes : Declares → Shape
  | .readWrite true => .lateKey
  | .readWrite false => .fixed
  | .readOnly => .fixed
  | .zone => .fixed

/-- The answer to a change before the first statement of a transaction that has a retry key or none. -/
def revises : Bool → Declares → Shape
  | true, .readOnly => .dropsKey
  | false, .readOnly => .takes
  | _, .readWrite _ => .takes
  | _, .zone => .takes

/-- Whether a transaction takes a change of its characteristics. -/
def shapes : Stands → Bool → Declares → Shape
  | .idle, autoCommit, _ => if autoCommit then .outside else .takes
  | .undeclared, _, _ => .takes
  | .declared, _, _ => .takes
  | .unopened keyed, _, to => revises keyed to
  | .pinned, _, to => fixes to
  | .staged _, _, to => fixes to
  | .failed, _, to => fixes to

/-- The basis that a phase holds, or `fresh` where it holds none. -/
def held : Phase Basis Op → Basis → Basis
  | .pending _, fresh => fresh
  | .reading basis, _ => basis
  | .writing _ .unopened, fresh => fresh
  | .writing _ (.optimistic basis), _ => basis
  | .writing _ (.confirmed basis _), _ => basis

/-- The answer to a query, by the decisions of production. -/
def answered (phase : Phase Basis Op) (keyed failed autoCommit : Bool) (fresh : Basis) : Outcome Basis Op :=
  match readsAt (standing keyed phase failed) autoCommit with
  | .refused => .refused
  | .kept => .read (held phase fresh)
  | .fixed => .read fresh
  | .once => .read fresh
  | .staged =>
    match confirms (standing keyed phase failed) with
    | .openFresh => .read fresh
    | .reopen => .read fresh
    | .goesOn => .read (held phase fresh)

theorem a_query_is_answered_as_production_decides (phase : Phase Basis Op) (keyed failed autoCommit : Bool) (fresh : Basis) :
    (step (.active phase failed) (.query fresh)).2 = answered phase keyed failed autoCommit fresh := by
  rcases phase with ⟨_ | _⟩ | _ | ⟨_, _ | _ | _⟩ <;> cases failed <;> rfl

/-- The answer to a write, by the decision of production. -/
def written (phase : Phase Basis Op) (keyed failed : Bool) : Outcome Basis Op :=
  match stages (standing keyed phase failed) with
  | .begins => .done
  | .continues => .done
  | .readOnly => .refused

theorem a_write_is_taken_as_production_decides (phase : Phase Basis Op) (keyed failed : Bool) (op : Op) (basis : Basis)
    (confirmed : Bool) :
    (step (.active phase failed) (.dml op basis confirmed)).2 = written phase keyed failed := by
  rcases phase with ⟨_ | _⟩ | _ | ⟨_, _ | _ | _⟩ <;> cases failed <;> rfl

/-- After a query the transaction stays open, and it takes no change of its characteristics. -/
theorem a_query_fixes_the_characteristics (phase : Phase Basis Op) (failed : Bool) (fresh : Basis) :
    ∃ after stopped, (step (.active phase failed) (.query fresh)).1 = .active after stopped ∧
      ∀ keyed autoCommit to, shapes (standing keyed after stopped) autoCommit to ≠ .takes := by
  rcases phase with ⟨_ | _⟩ | _ | ⟨_, _ | _ | _⟩ <;> cases failed <;>
    refine ⟨_, _, rfl, ?_⟩ <;> intro keyed autoCommit to <;>
    rcases to with _ | _ | ⟨_ | _⟩ <;> simp [shapes, fixes, standing]

/-- An open transaction that has a retry key never becomes read-only, which would lose the key. -/
theorem a_declared_key_is_not_dropped (operations : List Op) (hold : Hold Basis) (failed autoCommit : Bool) :
    shapes (standing true (.writing operations hold) failed) autoCommit .readOnly ≠ .takes := by
  rcases hold with _ | _ | _ <;> cases failed <;> simp [shapes, fixes, revises, standing]

/-- On conflict, the session can resolve again exactly when the submission carries no client basis. -/
theorem a_confirmed_commit_carries_the_basis_that_blocks_retry
    (buffered : List Op) (basis : Basis) (shown : Bool) (result : Resolution) :
    step (.active (.writing buffered (.confirmed basis shown)) false : Session Basis Op) .commit =
      (.idle, .submit buffered (if mayResolveAgain shown then none else some basis)) ∧
    judgedAt (basisSettled true shown) result = .kept := by
  cases shown <;> cases result <;> exact ⟨rfl, rfl⟩

/-- Showing rows fixes the basis even if a separate confirmation is absent. -/
theorem a_shown_write_cannot_move_on_resolution_or_conflict (confirmed : Bool) (result : Resolution) :
    judgedAt (basisSettled confirmed true) result = .kept ∧ mayResolveAgain true = false := by
  cases confirmed <;> cases result <;> exact ⟨rfl, rfl⟩

/-- A successful RETURNING fixes the basis even if it returned no rows.
A failed RETURNING cannot erase an earlier observation. -/
theorem returning_keeps_every_observation (shown succeeded confirmed : Bool) (result : Resolution) :
    (mayResolveAgain (shownAfterReturning shown succeeded) = true ↔ shown = false ∧ succeeded = false) ∧
    (shown = true ∨ succeeded = true →
      judgedAt (basisSettled confirmed (shownAfterReturning shown succeeded)) result = .kept) := by
  cases shown <;> cases succeeded <;> cases result <;>
    simp [shownAfterReturning, mayResolveAgain, basisSettled, judgedAt]

/-- Neither a second draw nor a change of returned rows can repair a failed or empty resolution. -/
theorem draws_and_returning_keep_the_first_resolution (other shown : Bool) (result : Resolution) :
    judgedAt (basisSettled (opensConfirmed true other) shown) result = .kept ∧
    judgedAt (basisSettled (opensConfirmed other true) shown) result = .kept := by
  cases other <;> cases shown <;> cases result <;> exact ⟨rfl, rfl⟩

/-- A directory short of the claim, an incomplete history and a failed lookup all keep the key. -/
theorem a_rebound_key_needs_a_complete_miss (original : OriginalBirth) (position firstClaim : Nat)
    (read : Bool) :
    keyAfterMiss (if read then historyAt original position firstClaim else none) = .released ↔
      read = true ∧ original = .ended ∧ firstClaim ≤ position := by
  cases original <;> cases read <;> by_cases covers : firstClaim ≤ position <;>
    simp [historyAt, keyAfterMiss, covers]

theorem a_staged_failure_needs_an_unsettled_basis_and_no_stop
    (confirmed shown cancelled detached requestCancelled : Bool) :
    judgedAt (basisSettled confirmed shown)
        (resolutionOf (.failure (stagedStop cancelled detached requestCancelled))) = .fresh ↔
      confirmed = false ∧ shown = false ∧ cancelled = false ∧ detached = false ∧ requestCancelled = false := by
  cases confirmed <;> cases shown <;> cases cancelled <;> cases detached <;> cases requestCancelled <;>
    simp [judgedAt, basisSettled, resolutionOf, stagedStop]

theorem an_optimistic_resolution_rechecks_only_empty_or_failed (result : Resolution) :
    judgedAt (basisSettled (opensConfirmed false false) false) result = .fresh ↔
      result = .empty ∨ result = .failed := by
  cases result <;> simp [judgedAt, basisSettled, opensConfirmed]

theorem a_lost_snapshot_is_told_before_even_inspection (request : Request) :
    replyTo (some .lostSnapshot) request = .overtaken ↔ request ≠ .finish := by
  cases request <;> simp [replyTo]

theorem a_failed_transaction_can_end_but_cannot_submit (failure : Failure) (phase : Phase Basis Op) :
    replyTo (some failure) .finish = .accepted ∧
    replyTo (some failure) .commit ≠ .accepted ∧
    replyTo (some failure) .work ≠ .accepted ∧
    step (.active phase true) .commit = (.active phase true, .refused) ∧
    step (.active phase true) .rollback = (.idle, .done) := by
  cases failure <;> simp [replyTo, step]

theorem staging_a_write_fixes_its_zone (keyed confirmed : Bool) (buffered : List Op)
    (hold : Hold Basis) (basis : Basis) :
    zoneTarget (standing keyed (.writing buffered (hold.opened basis confirmed)) false) = .fixed := by
  cases hold <;> cases confirmed <;> rfl

theorem only_an_unqualified_read_can_use_the_newest_rows (token time clock : Bool) :
    (readSource token time clock = .newest ↔ token = false ∧ time = false ∧ clock = false) ∧
    (readSource token time clock = .namedCut ↔ token = true) := by
  cases token <;> cases time <;> cases clock <;> simp [readSource]

/-- Replacing a staged resolution never starts another optimistic read. -/
theorem only_a_new_write_without_draws_may_open_locally (origin : AttemptOrigin) :
    freshMode origin = .optimistic ↔ origin = .fresh false := by
  rcases origin with _ | ⟨_ | _⟩ <;> simp [freshMode, opensConfirmed]

#print axioms first_query_resolves_pending_and_returns_the_captured_basis
#print axioms first_dml_resolves_only_an_unspecified_pending_transaction
#print axioms a_later_query_observes_the_pinned_basis
#print axioms pin_persists_through_every_nonterminal_sequence
#print axioms a_query_in_a_writing_transaction_keeps_its_writes
#print axioms a_shown_basis_persists_through_every_nonterminal_sequence
#print axioms the_commit_keeps_the_basis_that_was_shown
#print axioms admitted_dml_preserves_complete_operation_order
#print axioms writing_commit_submits_the_buffer_once
#print axioms rollback_and_close_discard_the_buffer_without_submission
#print axioms failed_transactions_reject_queries_dml_and_commit
#print axioms a_closed_session_remains_closed
#print axioms a_query_is_answered_as_production_decides
#print axioms a_write_is_taken_as_production_decides
#print axioms a_query_fixes_the_characteristics
#print axioms a_declared_key_is_not_dropped
#print axioms a_confirmed_commit_carries_the_basis_that_blocks_retry
#print axioms only_an_unseen_conflict_retries
#print axioms a_shown_write_cannot_move_on_resolution_or_conflict
#print axioms returning_keeps_every_observation
#print axioms a_renewable_read_never_requires_a_new_transaction
#print axioms a_lost_key_requires_a_new_transaction_only_after_a_stop
#print axioms either_stale_evidence_invalidates_a_pinned_read
#print axioms only_the_files_own_database_may_answer
#print axioms an_unanswered_file_probe_never_makes_the_loss_final
#print axioms a_missing_guard_preserves_the_original_diagnosis
#print axioms a_write_capture_rejects_both_kinds_of_replacement
#print axioms only_a_null_setting_clears_the_token
#print axioms a_named_token_must_already_be_held
#print axioms draws_and_returning_keep_the_first_resolution
#print axioms a_rebound_key_needs_a_complete_miss
#print axioms a_staged_failure_needs_an_unsettled_basis_and_no_stop
#print axioms an_optimistic_resolution_rechecks_only_empty_or_failed
#print axioms a_lost_snapshot_is_told_before_even_inspection
#print axioms a_failed_transaction_can_end_but_cannot_submit
#print axioms staging_a_write_fixes_its_zone
#print axioms only_an_unqualified_read_can_use_the_newest_rows
#print axioms only_a_new_write_without_draws_may_open_locally

end RTDB.Query.ExplicitSession
