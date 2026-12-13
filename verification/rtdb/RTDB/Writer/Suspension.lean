import Std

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
`effect_commits_beyond_erasure` counts that is no put into a table the record's own erase-only submit derives). -/

inductive Effect where
  | erase | tally | other
  deriving DecidableEq

inductive Entry where
  | transaction (effects : List Effect)
  | historyWindow | restored | control

def Entry.commitsBeyondErasure : Entry → Prop
  | .transaction effects => Effect.other ∈ effects
  | .historyWindow | .restored => True
  | .control => False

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

def scanFrom (fence released : Nat) (retry : Option Nat) : Nat :=
  max (retry.getD released) fence

theorem a_scan_cannot_read_a_record_at_or_before_the_fence
    (fence released position : Nat) (retry : Option Nat)
    (read : scanFrom fence released retry < position) : fence < position :=
  Nat.lt_of_le_of_lt (Nat.le_max_right ..) read

theorem a_retry_begins_at_the_verified_cut (fence released verified : Nat)
    (aboveFence : fence ≤ verified) :
    scanFrom fence released (some verified) = verified := Nat.max_eq_left aboveFence

inductive Reading where
  | erasure («from» ending : Nat)
  | nonErasure («from» ending position : Nat)
  | unread («from» ending : Nat)

def Reading.«from» : Reading → Nat
  | .erasure «from» _ | .nonErasure «from» _ _ | .unread «from» _ => «from»

def Reading.ending : Reading → Nat
  | .erasure _ ending | .nonErasure _ ending _ | .unread _ ending => ending

def Reading.readable : Reading → Bool
  | .unread .. => false
  | _ => true

inductive Recording where
  | extended (next : Record)
  | alreadyCovered
  | gap (verified : Nat)
  | unreadOrMoved

def Recording.releases : Recording → Bool
  | .extended _ | .alreadyCovered => true
  | .gap _ | .unreadOrMoved => false

def Recording.retryFrom (retried : Bool) : Recording → Option Nat
  | .gap verified => if retried then none else some verified
  | _ => none

def beforeBreach (startAt : Nat) : Option Nat → Bool
  | none => true
  | some breach => decide (startAt < breach)

def recordReading (state : Record) (reading : Reading) (casApplied : Bool) : Recording :=
  match state with
  | .suspended receipt verified breach retired =>
    if !reading.readable then .unreadOrMoved
    else if verified < reading.from ∧ beforeBreach reading.from breach = true then .gap verified
    else
      match reading with
      | .erasure _ ending =>
        if ending ≤ verified ∨ breach.isSome = true then .alreadyCovered
        else if casApplied then .extended (.suspended receipt ending none retired) else .unreadOrMoved
      | .nonErasure _ _ position =>
        if (breach.map fun point => decide (point ≤ position)).getD false then .alreadyCovered
        else if receipt.fence < position ∧ casApplied = true then
          .extended (.suspended receipt verified (some (min position (breach.getD position))) retired)
        else .unreadOrMoved
      | .unread .. => .unreadOrMoved
  | _ => .unreadOrMoved

def releaseRolled (released : Nat) (recorded : Recording) (reading : Reading) : Nat :=
  if reading.readable = true ∧ reading.from < reading.ending ∧ recorded.releases = true
  then max released reading.ending else released

theorem a_gap_holds_the_release_cut_and_retries_from_the_verified_head
    (receipt : Receipt) (verified retired released : Nat) (breach : Option Nat)
    (reading : Reading) (casApplied : Bool)
    (readable : reading.readable = true) (ahead : verified < reading.from)
    (before : beforeBreach reading.from breach = true) :
    let recorded := recordReading (.suspended receipt verified breach retired) reading casApplied
    releaseRolled released recorded reading = released ∧
      recorded.retryFrom false = some verified ∧ recorded.retryFrom true = none := by
  simp [recordReading, readable, ahead, before, releaseRolled, Recording.releases, Recording.retryFrom]

theorem an_empty_range_or_a_failed_recording_cannot_extend_the_release_cut
    (released : Nat) (recorded : Recording) (reading : Reading) :
    (reading.ending ≤ reading.from → releaseRolled released recorded reading = released) ∧
      releaseRolled released .unreadOrMoved reading = released := by
  refine ⟨?_, by simp [releaseRolled, Recording.releases]⟩
  intro empty
  simp [releaseRolled, Nat.not_lt_of_ge empty]

theorem a_recorded_breach_can_release_its_segment
    (released startAt ending position : Nat) (next : Record) (nonempty : startAt < ending) :
    ending ≤ releaseRolled released (.extended next) (.nonErasure startAt ending position) := by
  simpa [releaseRolled, Reading.readable, Reading.from, Reading.ending, Recording.releases, nonempty]
    using (Nat.le_max_right released ending)

theorem extending_an_unbreached_prefix_requires_overlap_and_a_successful_cas
    (receipt : Receipt) (verified retired startAt ending : Nat) (casApplied : Bool)
    (extended : recordReading (.suspended receipt verified none retired) (.erasure startAt ending)
      casApplied = .extended (.suspended receipt ending none retired)) :
    startAt ≤ verified ∧ verified < ending ∧ casApplied = true := by
  by_cases gap : verified < startAt
  · simp [recordReading, Reading.readable, Reading.from, beforeBreach, gap] at extended
  · by_cases covered : ending ≤ verified
    · simp [recordReading, Reading.readable, Reading.from, beforeBreach, gap, covered] at extended
    · cases casApplied with
      | false => simp [recordReading, Reading.readable, Reading.from, beforeBreach, gap, covered] at extended
      | true => exact ⟨by omega, by omega, rfl⟩

theorem an_accepted_clean_scan_extends_the_contiguous_prefix
    (entries : Nat → Entry) (receipt : Receipt) (verified retired startAt ending : Nat)
    (casApplied : Bool)
    (extended : recordReading (.suspended receipt verified none retired) (.erasure startAt ending)
      casApplied = .extended (.suspended receipt ending none retired))
    (prior : ∀ pos, receipt.fence < pos → pos ≤ verified → ¬(entries pos).commitsBeyondErasure)
    (read : ∀ pos, startAt < pos → pos ≤ ending → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, receipt.fence < pos → pos ≤ ending → ¬(entries pos).commitsBeyondErasure := by
  have overlap := (extending_an_unbreached_prefix_requires_overlap_and_a_successful_cas
    receipt verified retired startAt ending casApplied extended).1
  exact rereading_from_an_earlier_segment_does_not_leave_a_gap entries
    receipt.fence startAt verified ending overlap prior read

theorem a_recorded_breach_keeps_later_verified_reading_from_moving_the_prefix
    (receipt : Receipt) (verified retired breach startAt ending : Nat) (casApplied : Bool)
    (afterBreach : breach ≤ startAt) :
    recordReading (.suspended receipt verified (some breach) retired) (.erasure startAt ending) casApplied =
      .alreadyCovered := by
  simp [recordReading, Reading.readable, Reading.from, beforeBreach, Nat.not_lt_of_ge afterBreach]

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
