import Std

/-!
Suspension of a database: which calls its writer admits, and which prefix of its log only erases.

The standing in the head annex holds the suspension (`RTDB.Cell.Standing`), and its verified prefix moves there with each
erase (`Standing.verifiedAfter`, link area `parked_step`). `scopeDecision` is linked in area `scope_verdict`.
-/

namespace RTDB.Writer.Suspension

structure Request where
  epoch : Nat
  key : Nat
  deriving DecidableEq

structure Receipt where
  request : Request
  fence : Nat
  deriving DecidableEq

structure Resume where
  suspension : Receipt
  key : Nat
  through : Nat
  deriving DecidableEq

inductive Record where
  | vacant
  | suspending (request : Request) (retired : Nat)
  | suspended (receipt : Receipt) (verified : Nat) (nonErasure : Option Nat) (retired : Nat)
  | resuming (resume : Resume) (retired : Nat)
  | resumed (resume : Resume) (successor retired : Nat)

def Record.retiredThrough : Record → Nat
  | .vacant => 0
  | .suspending _ retired | .suspended _ _ _ retired
  | .resuming _ retired | .resumed _ _ retired => retired

def Record.blocksCommits : Record → Bool
  | .suspending .. | .suspended .. => true
  | .vacant | .resuming .. | .resumed .. => false

inductive Step : Record → Record → Prop where
  | beginFirst (request : Request) (live : 0 < request.epoch) :
      Step .vacant (.suspending request 0)
  | beginNext (previous : Resume) (successor retired : Nat) (request : Request)
      (live : retired < request.epoch) :
      Step (.resumed previous successor retired) (.suspending request retired)
  | decide (receipt : Receipt) (retired : Nat) :
      Step (.suspending receipt.request retired) (.suspended receipt receipt.fence none retired)
  | verify (receipt : Receipt) (startAt verified through retired : Nat)
      (overlap : startAt ≤ verified) (advance : verified ≤ through) :
      Step (.suspended receipt verified none retired) (.suspended receipt through none retired)
  | recordNonErasure (receipt : Receipt) (verified retired position : Nat) (old : Option Nat)
      (aboveFence : receipt.fence < position) :
      Step (.suspended receipt verified old retired)
        (.suspended receipt verified (some (min position (old.getD position))) retired)
  | clear (resume : Resume) (retired observedVersion : Nat)
      (allRetired : retired ≤ observedVersion) (oldRetired : resume.suspension.request.epoch ≤ observedVersion) :
      Step (.suspended resume.suspension resume.through none retired) (.resuming resume observedVersion)
  | install (resume : Resume) (retired successor : Nat) (fresh : retired < successor) :
      Step (.resuming resume retired) (.resumed resume successor retired)

theorem a_transition_never_unretires_an_epoch {before after : Record} (step : Step before after) :
    before.retiredThrough ≤ after.retiredThrough := by
  cases step <;> simp [Record.retiredThrough] <;> assumption

theorem clearing_retires_the_observed_head_and_requires_the_verified_cut (receipt : Receipt)
    (verified retired observedVersion : Nat) (resume : Resume)
    (step : Step (.suspended receipt verified none retired) (.resuming resume observedVersion)) :
    verified = resume.through ∧ receipt = resume.suspension ∧
      retired ≤ observedVersion ∧ receipt.request.epoch ≤ observedVersion := by
  cases step
  exact ⟨rfl, rfl, by assumption, by assumption⟩

theorem a_recorded_non_erasure_blocks_clearing (receipt : Receipt) (resume : Resume)
    (verified position retired parkVersion : Nat) :
    ¬ Step (.suspended receipt verified (some position) retired) (.resuming resume parkVersion) := by
  intro clear
  cases clear

theorem reporting_a_non_erasure_preserves_the_earliest_position (first later : Nat) :
    min later ((some first : Option Nat).getD later) ≤ first ∧
      min later ((some first : Option Nat).getD later) ≤ later :=
  ⟨Nat.min_le_right .., Nat.min_le_left ..⟩

theorem the_successor_epoch_is_fresh (resume : Resume) (retired successor : Nat)
    (step : Step (.resuming resume retired) (.resumed resume successor retired)) :
    retired < successor := by
  cases step
  assumption

inductive SuspendReply where
  | receipt (value : Receipt)
  | retired
  | pending
  deriving DecidableEq

def suspensionReply (record : Record) (request : Request) : SuspendReply :=
  let otherwise : SuspendReply := if request.epoch ≤ record.retiredThrough then .retired else .pending
  match record with
  | .suspended receipt .. => if receipt.request = request then .receipt receipt else otherwise
  | _ => otherwise

def resumeDecision (record : Record) (epoch key : Nat) : Option Resume :=
  match record with
  | .resuming resume _ | .resumed resume _ _ =>
      if resume.suspension.request.epoch = epoch ∧ resume.key = key then some resume else none
  | _ => none

theorem verification_preserves_the_suspend_reply (receipt : Receipt) (request : Request)
    (before through retired : Nat) (beforeBreach afterBreach : Option Nat) :
    suspensionReply (.suspended receipt before beforeBreach retired) request =
      suspensionReply (.suspended receipt through afterBreach retired) request := rfl

theorem a_matching_suspend_retry_replays_its_receipt (receipt : Receipt) (verified retired : Nat)
    (breach : Option Nat) :
    suspensionReply (.suspended receipt verified breach retired) receipt.request = .receipt receipt := by
  simp [suspensionReply]

theorem clearing_retires_the_original_suspend_request (resume : Resume)
    (retired observedVersion : Nat)
    (step : Step (.suspended resume.suspension resume.through none retired) (.resuming resume observedVersion)) :
    suspensionReply (.resuming resume observedVersion) resume.suspension.request = .retired := by
  obtain ⟨_, _, _, retiredEpoch⟩ :=
    clearing_retires_the_observed_head_and_requires_the_verified_cut _ _ _ _ _ step
  simp [suspensionReply, Record.retiredThrough, retiredEpoch]

theorem installing_the_successor_preserves_the_resume_decision (resume : Resume)
    (epoch key successor retired : Nat) :
    resumeDecision (.resuming resume retired) epoch key =
      resumeDecision (.resumed resume successor retired) epoch key := rfl

def retryResume (retained : Option Resume) (record : Record) (epoch key : Nat) : Option Resume :=
  retained.or (resumeDecision record epoch key)

theorem a_retained_resume_receipt_precedes_redriving
    (receipt : Resume) (record : Record) (epoch key : Nat) :
    retryResume (some receipt) record epoch key = some receipt := rfl

theorem a_matching_resume_can_recover_its_retained_register_decision
    (resume : Resume) (successor retired : Nat) :
    retryResume none (.resumed resume successor retired) resume.suspension.request.epoch resume.key =
      some resume := by
  simp [retryResume, resumeDecision]

inductive ScopeDecision where
  | allowed | suspended | gone
  deriving DecidableEq

def scopeDecision (record : Record) (epoch : Option Nat) : ScopeDecision :=
  match epoch with
  | none => .allowed
  | some bound =>
      if bound ≤ record.retiredThrough then .gone
      else if record.blocksCommits then .suspended else .allowed

theorem an_epoch_call_is_rejected_under_suspension (record : Record) (epoch : Nat)
    (suspended : record.blocksCommits = true) :
    scopeDecision record (some epoch) ≠ .allowed := by
  by_cases retired : epoch ≤ record.retiredThrough <;> simp [scopeDecision, retired, suspended]

theorem a_retired_call_is_gone (record : Record) (epoch : Nat) (retired : epoch ≤ record.retiredThrough) :
    scopeDecision record (some epoch) = .gone := by
  simp [scopeDecision, retired]

def PoolAllowed (namedPool : Option Bool) : Prop := namedPool ≠ some false

def LiveSeat (ownedFence : Option Bool) : Prop := ownedFence = some false

def requestedEpoch (named : Option Nat) (current : Nat) : Nat := named.getD current

/-- The record is the grant sampled again after the head observation. -/
def ScopedRead (record : Record) (pool ownedFence : Option Bool) (named : Option Nat) (current : Nat) : Prop :=
  PoolAllowed pool ∧ LiveSeat ownedFence ∧ requestedEpoch named current = current ∧
    scopeDecision record (some current) = .allowed

theorem a_scoped_read_holds_the_requested_live_epoch
    {record : Record} {pool ownedFence : Option Bool} {named : Option Nat} {current : Nat}
    (read : ScopedRead record pool ownedFence named current) :
    pool ≠ some false ∧ ownedFence = some false ∧ (named = none ∨ named = some current) ∧
      record.retiredThrough < current ∧ record.blocksCommits = false := by
  obtain ⟨same, owner, bound, allowed⟩ := read
  refine ⟨same, owner, ?_, ?_, ?_⟩
  · cases named with
    | none => exact Or.inl rfl
    | some epoch => exact Or.inr (congrArg some (show epoch = current from bound))
  · apply Nat.lt_of_not_ge
    intro behind
    rw [a_retired_call_is_gone record current behind] at allowed
    cases allowed
  · cases blocked : record.blocksCommits with
    | false => rfl
    | true => exact False.elim (an_epoch_call_is_rejected_under_suspension record current blocked allowed)

theorem a_writer_seen_at_clear_is_gone (resume : Resume) (observedVersion epoch : Nat)
    (visible : epoch ≤ observedVersion) :
    scopeDecision (.resuming resume observedVersion) (some epoch) = .gone :=
  a_retired_call_is_gone _ _ visible

inductive Route where
  | writerAuthority | headsEvidence

def routeScope (route : Route) (record : Record) (epoch : Option Nat) : ScopeDecision :=
  match route with
  | .writerAuthority => scopeDecision record epoch
  | .headsEvidence => .allowed

theorem suspension_blocks_bound_writer_authority_calls (record : Record) (epoch : Nat)
    (suspended : record.blocksCommits = true) :
    routeScope .writerAuthority record (some epoch) ≠ .allowed :=
  an_epoch_call_is_rejected_under_suspension record epoch suspended

theorem heads_evidence_uses_its_own_route (record : Record) (epoch : Option Nat) :
    routeScope .headsEvidence record epoch = .allowed := rfl

/-! The request kind a suspension admits (pass E §141): `writer.rs` `transact_kind`, `granted_kind` and their wake and
scope paths are modelled in `RTDB.Writer.SuspensionKind`, which replaces the retired `Transact::erasure_only` model.

The append backstop's record predicate below is abstract: `other` is any effect `tx/src/log_entry.rs`
`effects_commit_beyond_erasure` counts for the record (`SuspensionKind.effectsCommitBeyondErasure`: an effect
`EffectKind::commits_beyond_erasure` counts that is no put into a table the record's own erase-only submit derives). -/

inductive Effect where
  | erase | tally | other
  deriving DecidableEq

/-- The events of a database's turn book. -/
inductive TurnEvent where
  | reserved | redeemed | ended | lapsed
  deriving DecidableEq

/-- A staging root: `stock` names the staged parts with their charge and custody, and `releases` the ledger of releases. -/
structure Staging where
  stock : Option Nat
  releases : Option Nat
  deriving DecidableEq

structure StagingEdit where
  before : Staging
  after : Staging
  decided : Bool

/-- `StagingRootEdit::only_expires_releases`. -/
def StagingEdit.onlyExpires (edit : StagingEdit) : Prop :=
  edit.after.stock = edit.before.stock ∧ edit.decided = false ∧
    edit.before.releases ≠ none ∧ edit.after.releases ≠ edit.before.releases

inductive Entry where
  | transaction (effects : List Effect)
  | historyWindow | restored | control
  | turn (event : TurnEvent)
  | staging (edit : StagingEdit)

def Entry.commitsBeyondErasure : Entry → Prop
  | .transaction effects => Effect.other ∈ effects
  | .historyWindow | .restored => True
  | .control => False
  | .turn event => event ≠ .lapsed
  | .staging edit => ¬edit.onlyExpires

def appendAdmitted (record : Record) (entry : Entry) : Prop :=
  record.blocksCommits = true → ¬entry.commitsBeyondErasure

theorem the_append_backstop_rejects_non_erasure (record : Record) (entry : Entry)
    (suspended : record.blocksCommits = true) (ordinary : entry.commitsBeyondErasure) :
    ¬appendAdmitted record entry :=
  fun admitted => admitted suspended ordinary

theorem erasures_and_their_tallies_survive_the_append_check (record : Record) :
    appendAdmitted record (.transaction [.erase, .tally]) := by
  simp [appendAdmitted, Entry.commitsBeyondErasure]

theorem maintenance_records_survive_the_append_check (record : Record) :
    appendAdmitted record .control := by
  simp [appendAdmitted, Entry.commitsBeyondErasure]

/-- An erase waits for a root without a turn from before it, so a suspended database has to record that the turn lapsed. -/
theorem only_the_lapse_of_a_turn_is_admitted (record : Record) (event : TurnEvent)
    (suspended : record.blocksCommits = true) :
    appendAdmitted record (.turn event) ↔ event = .lapsed := by
  cases event <;> simp [appendAdmitted, Entry.commitsBeyondErasure, suspended]

theorem a_staging_edit_is_admitted_only_as_an_expiry_of_releases (record : Record) (edit : StagingEdit)
    (suspended : record.blocksCommits = true) :
    appendAdmitted record (.staging edit) ↔ edit.onlyExpires :=
  ⟨fun admitted => Classical.not_not.mp (admitted suspended), fun expires _ beyond => beyond expires⟩

/-- A Stage, an Abandon and a settlement each change the stock, so a suspended database refuses them outside an erase. -/
theorem an_edit_of_the_staged_stock_is_no_expiry (edit : StagingEdit)
    (changed : edit.after.stock ≠ edit.before.stock) : ¬edit.onlyExpires :=
  fun expires => changed expires.1

theorem verification_extends_only_a_clean_prefix (entries : Nat → Entry) (fence verified through : Nat)
    (prior : ∀ pos, fence < pos → pos ≤ verified → ¬(entries pos).commitsBeyondErasure)
    (checked : ∀ pos, verified < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, fence < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure := by
  intro pos afterFence atMostThrough
  by_cases earlier : pos ≤ verified
  · exact prior pos afterFence earlier
  · exact checked pos (by omega) atMostThrough

theorem both_park_reads_extend_the_verified_prefix (entries : Nat → Entry)
    (fence verified first parked : Nat)
    (prior : ∀ pos, fence < pos → pos ≤ verified → ¬(entries pos).commitsBeyondErasure)
    (beforePark : ∀ pos, verified < pos → pos ≤ first → ¬(entries pos).commitsBeyondErasure)
    (afterPark : ∀ pos, first < pos → pos ≤ parked → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, fence < pos → pos ≤ parked → ¬(entries pos).commitsBeyondErasure :=
  verification_extends_only_a_clean_prefix entries fence first parked
    (verification_extends_only_a_clean_prefix entries fence verified first prior beforePark) afterPark

theorem rereading_from_an_earlier_segment_does_not_leave_a_gap (entries : Nat → Entry)
    (fence startAt verified through : Nat) (overlap : startAt ≤ verified)
    (prior : ∀ pos, fence < pos → pos ≤ verified → ¬(entries pos).commitsBeyondErasure)
    (read : ∀ pos, startAt < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, fence < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure :=
  verification_extends_only_a_clean_prefix entries fence verified through prior
    (fun pos after throughPos => read pos (Nat.lt_of_le_of_lt overlap after) throughPos)

/-- `writer/src/pipeline/suspension.rs` `read_suspended`: a scan starts after the later of the fence and the release cut. -/
def scanFrom (fence released : Nat) : Nat :=
  max released fence

def needsScan (covered through : Nat) : Prop := covered < through

def readsAll (read ending : Nat) : Prop := ending ≤ read

/-- The writer skips by log position and checks completion by stream version. -/
theorem a_complete_scan_extends_the_clean_prefix (entries : Nat → Entry)
    (version : Nat → Nat) (ordered : ∀ a b, a ≤ b → version a ≤ version b)
    (fence released through : Nat)
    (prior : ∀ pos, fence < pos → pos ≤ released → ¬(entries pos).commitsBeyondErasure)
    (evidence : needsScan (scanFrom fence released) through →
      ∃ read, readsAll read (version through) ∧
        ∀ pos, scanFrom fence released < pos → version pos ≤ read → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, fence < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure := by
  intro pos afterFence inRange
  by_cases earlier : pos ≤ released
  · exact prior pos afterFence earlier
  · have beyond : scanFrom fence released < pos := by unfold scanFrom; omega
    obtain ⟨read, reached, clean⟩ := evidence (Nat.lt_of_lt_of_le beyond inRange)
    exact clean pos beyond (Nat.le_trans (ordered pos through inRange) reached)

theorem a_scan_cannot_read_a_record_at_or_before_the_fence
    (fence released position : Nat)
    (read : scanFrom fence released < position) : fence < position :=
  Nat.lt_of_le_of_lt (Nat.le_max_right ..) read

def coveredDrop (covered released ending : Nat) : Prop :=
  ending ≤ min covered released

theorem a_covered_drop_cannot_cross_the_release_cut (covered released ending : Nat)
    (allowed : coveredDrop covered released ending) :
    ending ≤ released :=
  Nat.le_trans allowed (Nat.min_le_right ..)

theorem a_read_before_the_flag_cannot_seal_after_the_park
    (headAt : Nat → Nat) (read admission flag park «seal» : Nat)
    (ordered : read ≤ admission) (oldAdmission : admission < flag) (flagged : flag ≤ park)
    (afterPark : park ≤ «seal») (advances : ∀ observed, observed < park → headAt observed < headAt park)
    (monotone : ∀ a b, a ≤ b → headAt a ≤ headAt b) :
    headAt read ≠ headAt «seal» := by
  have advanced := advances read (by omega)
  have reached := monotone park «seal» afterPark
  exact Nat.ne_of_lt (Nat.lt_of_lt_of_le advanced reached)

end RTDB.Writer.Suspension
