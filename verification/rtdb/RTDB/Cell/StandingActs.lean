import RTDB.Cell.Standing

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass C1, `C1-lifecycle-acts`: the order of `LifecycleActs::{suspend, resume}` over `Standing::step`, after the
design-partner rulings C1a (2b351218a1) and C1b (a49d53c14d).

- C1b: once a `Park`, `End` or `DeclareLost` seal has landed, the plan releases the database's tenancy before its
  post-seal records, its exact due report and its hygiene, so a failure of any of these leaves no seat held on a
  suspended or ended database (`a_landed_releasing_seal_releases_the_tenancy`). A suspension that parks steps through
  `Suspending` to `Suspended`, whose service requires no idle seat, and the park's landing releases the seat
  (`a_landed_suspension_is_suspended_and_holds_no_seat`).
- C1a: a resume retires through the suspension's writer epoch (never the head version), seats its successor at one
  past the retired epochs under `Resuming`, and steps `CompleteResume` and commits `Serving` only once that seat has
  landed (`a_resume_serves_only_after_its_successor_is_seated`), so its `CompleteResume` is never refused as retired,
  whatever the head version (`a_resume_from_a_suspension_serves_above_its_writer_epoch`), and an equivocated or failed
  seat never serves.

Production correspondence (`shells/standing.json`, the `rust/crates/cell/src/lifecycle/acts.rs` rules):
- `execute_seal_plan_locked`: `releases_tenancy` over `SealOp::{Park, End, DeclareLost}`, the cover report, `apply_seal`,
  the equivocation arm (`record_equivocation_quarantine`, which releases the tenancy last), the release
  (`tenancy.swap_state(TenancyState::Released)`, `prune_if_released`), then `write_post_seal_records`, the exact report
  and `run_hygiene`, each propagating its error (`tenancyAfter`, `planResult`);
- `LifecycleActs::suspend`: `BeginSuspend` then `CompleteSuspend` under one identity and cut, sealed by
  `SealOp::Park { next_standing: suspended }` (`suspendStanding`);
- `LifecycleActs::resume`: the identity of a `Suspended` or `Resuming` service, `retire_through = identity.writer_epoch`,
  `BeginResume { expected_head, retire_through }`, `successor_epoch = retired_through + 1`, `SealOp::Seat` under the
  `Resuming` standing, the equivocation arm, then `CompleteResume { successor_epoch }` and
  `SealOp::CommitStanding { expected_version: seated_version, next_standing: serving }` (`resume`, `afterBegin`,
  `afterSeat`).
The shell's mutants (release after the exact report or hygiene, retire through the head version, a successor from the
head version, complete before the seat) are the `Controls` below.

Modelling choices: a store call that errs is a fault flag; `apply_seal` answers `none` (an error), `Sealed.equivocated`
or `Sealed.sealed version`. The seat's own epoch and the `Resuming` standing it carries are the act's, so the model
records the successor and the seated version only. Heads and digests are naturals, as in `RTDB.Cell.Standing`.
-/

namespace RTDB.Cell.StandingActs

open RTDB.Cell.Standing

/-! ## The seal plan -/

/-- `SealOp`, by the kind `execute_seal_plan_locked` reads. -/
inductive SealKind where
  | commitStanding
  | seat
  | park
  | endSeal
  | declareLost
  deriving DecidableEq

/-- `releases_tenancy`: `matches!(plan.seal, SealOp::Park { .. } | SealOp::End { .. } | SealOp::DeclareLost { .. })`. -/
def SealKind.releasesTenancy : SealKind → Bool
  | .park => true
  | .endSeal => true
  | .declareLost => true
  | .commitStanding => false
  | .seat => false

/-- `SealOutcome`. -/
inductive Sealed where
  | sealed (version : Nat)
  | equivocated
  deriving DecidableEq

/-- `TenancyState`, as far as the act moves it. -/
inductive Tenancy where
  | held
  | released
  deriving DecidableEq

/-- What each store call of the plan answers: `true` where it errs; `seal` is `none` where `apply_seal` errs. -/
structure Faults where
  coverReport : Bool
  «seal» : Option Sealed
  quarantine : Bool
  postRecords : Bool
  exactReport : Bool
  hygiene : Bool

/-- The step of the plan whose error propagated. -/
inductive Stage where
  | coverReport
  | «seal»
  | quarantine
  | postRecords
  | exactReport
  | hygiene
  deriving DecidableEq

inductive PlanResult where
  | ok (outcome : Sealed)
  | failed (stage : Stage)
  deriving DecidableEq

/-- The tenancy after `execute_seal_plan_locked`: released right after a releasing seal lands (C1b), or at the end of
the equivocation arm, and otherwise as it was. -/
def tenancyAfter (kind : SealKind) (f : Faults) (t : Tenancy) : Tenancy :=
  if f.coverReport then t else
  match f.«seal» with
  | none => t
  | some .equivocated => if f.quarantine then t else .released
  | some (.sealed _) => if kind.releasesTenancy then .released else t

/-- The plan's answer: the first error in the order cover report, seal, post-seal records, exact report, hygiene. -/
def planResult (f : Faults) : PlanResult :=
  if f.coverReport then .failed .coverReport else
  match f.«seal» with
  | none => .failed .«seal»
  | some .equivocated => if f.quarantine then .failed .quarantine else .ok .equivocated
  | some (.sealed v) =>
    if f.postRecords then .failed .postRecords
    else if f.exactReport then .failed .exactReport
    else if f.hygiene then .failed .hygiene
    else .ok (.sealed v)

/-- C1b: once a releasing seal has landed, the tenancy is released whatever the post-seal records, the exact report
and the hygiene answer. -/
theorem a_landed_releasing_seal_releases_the_tenancy (kind : SealKind) (f : Faults) (t : Tenancy) (v : Nat)
    (releasing : kind.releasesTenancy = true) (covered : f.coverReport = false) (landed : f.«seal» = some (.sealed v)) :
    tenancyAfter kind f t = .released := by
  simp [tenancyAfter, releasing, covered, landed]

/-- An exact report that fails after the park landed fails the act, and leaves no seat held. -/
theorem a_failed_exact_report_after_a_landed_park_still_releases (f : Faults) (t : Tenancy) (v : Nat)
    (covered : f.coverReport = false) (landed : f.«seal» = some (.sealed v)) (recorded : f.postRecords = false)
    (failing : f.exactReport = true) :
    planResult f = .failed .exactReport ∧ tenancyAfter .park f t = .released := by
  constructor
  · simp [planResult, covered, landed, recorded, failing]
  · simp [tenancyAfter, SealKind.releasesTenancy, covered, landed]

/-- Failing hygiene after the park landed fails the act, and leaves no seat held. -/
theorem a_failed_hygiene_after_a_landed_park_still_releases (f : Faults) (t : Tenancy) (v : Nat)
    (covered : f.coverReport = false) (landed : f.«seal» = some (.sealed v)) (recorded : f.postRecords = false)
    (reported : f.exactReport = false) (failing : f.hygiene = true) :
    planResult f = .failed .hygiene ∧ tenancyAfter .park f t = .released := by
  constructor
  · simp [planResult, covered, landed, recorded, reported, failing]
  · simp [tenancyAfter, SealKind.releasesTenancy, covered, landed]

/-- A seal that did not land releases nothing. -/
theorem an_unlanded_seal_keeps_the_tenancy (kind : SealKind) (f : Faults) (t : Tenancy) (erred : f.«seal» = none) :
    tenancyAfter kind f t = t := by
  cases h : f.coverReport <;> simp [tenancyAfter, h, erred]

/-- A non-releasing seal (a `Seat` or a `CommitStanding`) never releases the tenancy on landing. -/
theorem a_seat_or_standing_commit_keeps_the_tenancy (kind : SealKind) (f : Faults) (t : Tenancy) (v : Nat)
    (keeping : kind.releasesTenancy = false) (landed : f.«seal» = some (.sealed v)) :
    tenancyAfter kind f t = t := by
  cases h : f.coverReport <;> simp [tenancyAfter, h, keeping, landed]

/-! ## Suspend -/

/-- The standing `LifecycleActs::suspend` parks under: `BeginSuspend` then `CompleteSuspend`, one identity and cut. -/
def suspendStanding (current : Standing) (identity : SuspensionId) (cut : Cut) : Option Standing :=
  match step current (.beginSuspend identity cut) with
  | .ok suspending =>
    match step suspending (.completeSuspend identity cut) with
    | .ok suspended => some suspended
    | .refused _ => none
  | .refused _ => none

/-- A serving database suspended by the act parks under `Suspended`, whose service holds no idle seat, and the park's
landing releases its seat, whatever the exact report and the hygiene answer. -/
theorem a_landed_suspension_is_suspended_and_holds_no_seat (retired : Nat) (quarantine : Option Quarantine)
    (identity : SuspensionId) (cut : Cut) (f : Faults) (t : Tenancy) (v : Nat) (covered : f.coverReport = false)
    (landed : f.«seal» = some (.sealed v)) :
    suspendStanding (.live (.serving retired) quarantine) identity cut =
        some (.live (.suspended identity cut cut.position none retired) quarantine) ∧
      (Service.suspended identity cut cut.position none retired).requiresIdleParked = true ∧
      tenancyAfter .park f t = .released := by
  refine ⟨?_, rfl, ?_⟩
  · simp [suspendStanding, step, liveStep, Outcome.lift]
  · simp [tenancyAfter, SealKind.releasesTenancy, covered, landed]

/-! ## Resume -/

/-- The suspension identity `LifecycleActs::resume` reads: a suspended or resuming database's. -/
def resumeIdentity : Service → Option SuspensionId
  | .serving _ => none
  | .suspending _ _ _ => none
  | .suspended identity _ _ _ _ => some identity
  | .resuming identity _ => some identity

/-- How `LifecycleActs::resume` ends. -/
inductive ResumeEnd where
  /-- `rtdb.multi/standing-state`: not suspended, or `BeginResume` did not step into `Resuming`. -/
  | refusedState
  /-- `BeginResume` or `CompleteResume` refused. -/
  | refused (refusal : LiveRefusal)
  /-- `apply_seal` of the `Seat` erred. -/
  | seatFailed
  /-- The seat equivocated: quarantine recorded, no `Serving`. -/
  | seatEquivocated
  /-- `CommitStanding { expected_version: seated, next_standing }` after seating `successor`. -/
  | serving (successor seated : Nat) (nextStanding : Standing)
  deriving DecidableEq

/-- After `BeginResume` stepped into `Resuming { retired_through: retired }`: seat `retired + 1`, and only once it has
landed step `CompleteResume` and commit `Serving`. -/
def afterSeat (identity : SuspensionId) (retired : Nat) (quarantine : Option Quarantine) : Option Sealed → ResumeEnd
  | none => .seatFailed
  | some .equivocated => .seatEquivocated
  | some (.sealed seated) =>
    match liveStep (.resuming identity retired) quarantine (.completeResume (retired + 1)) with
    | .refused refusal => .refused refusal
    | .ok nextStanding => .serving (retired + 1) seated nextStanding

/-- `BeginResume`'s answer, read as the act reads it. -/
def afterBegin (seat : Option Sealed) : Outcome LiveRefusal → ResumeEnd
  | .ok (.live (.resuming identity retired) quarantine) => afterSeat identity retired quarantine seat
  | .ok (.live (.serving _) _) => .refusedState
  | .ok (.live (.suspending _ _ _) _) => .refusedState
  | .ok (.live (.suspended _ _ _ _ _) _) => .refusedState
  | .ok (.ended _) => .refusedState
  | .refused refusal => .refused refusal

/-- `LifecycleActs::resume`: retire through the suspension's writer epoch. -/
def resume (service : Service) (quarantine : Option Quarantine) (expected : Expected) (seat : Option Sealed) :
    ResumeEnd :=
  match resumeIdentity service with
  | none => .refusedState
  | some identity => afterBegin seat (liveStep service quarantine (.beginResume expected identity.writerEpoch))

theorem complete_above (identity : SuspensionId) (retired : Nat) (quarantine : Option Quarantine) :
    liveStep (.resuming identity retired) quarantine (.completeResume (retired + 1)) =
      .ok (.live (.serving retired) quarantine) := by
  have above : ¬ (retired + 1 ≤ retired) := by omega
  simp [liveStep, above]

theorem afterSeat_sealed (identity : SuspensionId) (retired : Nat) (quarantine : Option Quarantine) (seated : Nat) :
    afterSeat identity retired quarantine (some (.sealed seated)) =
      .serving (retired + 1) seated (.live (.serving retired) quarantine) := by
  simp [afterSeat, complete_above]

theorem begin_from_suspended (identity : SuspensionId) (cut : Cut) (verified retired retireThrough : Nat) :
    liveStep (.suspended identity cut verified none retired) none
        (.beginResume { position := cut.position, version := cut.version } retireThrough) =
      .ok (.live (.resuming identity (max (max retired retireThrough) identity.writerEpoch)) none) := by
  simp [liveStep, mismatched]

/-- After `BeginResume`, the act serves only once its seat landed, at one past the retired epochs, and commits the
`Serving` standing `CompleteResume` stepped to. -/
theorem afterSeat_serving {identity : SuspensionId} {retired : Nat} {quarantine : Option Quarantine}
    {seat : Option Sealed} {successor seated : Nat} {nextStanding : Standing}
    (h : afterSeat identity retired quarantine seat = .serving successor seated nextStanding) :
    seat = some (.sealed seated) ∧ successor = retired + 1 ∧ nextStanding = .live (.serving retired) quarantine := by
  cases seat with
  | none => simp [afterSeat] at h
  | some outcome =>
    cases outcome with
    | equivocated => simp [afterSeat] at h
    | sealed v =>
      rw [afterSeat_sealed] at h
      cases h
      exact ⟨rfl, rfl, rfl⟩

/-- C1a: a resume commits `Serving` only after its successor's seat landed, with the version that seat sealed, at one
past the epochs `Resuming` retired, and with the `Serving` standing `CompleteResume` stepped to. -/
theorem a_resume_serves_only_after_its_successor_is_seated {service : Service} {quarantine : Option Quarantine}
    {expected : Expected} {seat : Option Sealed} {successor seated : Nat} {nextStanding : Standing}
    (h : resume service quarantine expected seat = .serving successor seated nextStanding) :
    seat = some (.sealed seated) ∧ ∃ retired q, successor = retired + 1 ∧ nextStanding = .live (.serving retired) q := by
  unfold resume at h
  cases hid : resumeIdentity service with
  | none => simp [hid] at h
  | some identity =>
    simp only [hid] at h
    cases hb : liveStep service quarantine (.beginResume expected identity.writerEpoch) with
    | refused refusal => simp [hb, afterBegin] at h
    | ok standing =>
      rw [hb] at h
      cases standing with
      | ended decision => simp [afterBegin] at h
      | live service' q =>
        cases service' with
        | serving r => simp [afterBegin] at h
        | suspending i c r => simp [afterBegin] at h
        | suspended i c v n r => simp [afterBegin] at h
        | resuming i r =>
          simp only [afterBegin] at h
          obtain ⟨landed, above, serving⟩ := afterSeat_serving h
          exact ⟨landed, r, q, above, serving⟩

/-- An equivocated seat never serves. -/
theorem an_equivocated_seat_never_serves (service : Service) (quarantine : Option Quarantine) (expected : Expected)
    (successor seated : Nat) (nextStanding : Standing) :
    resume service quarantine expected (some .equivocated) ≠ .serving successor seated nextStanding := by
  intro h
  have landed := (a_resume_serves_only_after_its_successor_is_seated h).1
  cases landed

/-- A seat that failed never serves. -/
theorem a_failed_seat_never_serves (service : Service) (quarantine : Option Quarantine) (expected : Expected)
    (successor seated : Nat) (nextStanding : Standing) :
    resume service quarantine expected none ≠ .serving successor seated nextStanding := by
  intro h
  have landed := (a_resume_serves_only_after_its_successor_is_seated h).1
  cases landed

/-- C1a: a suspended database resumed at its head serves once the seat lands, whatever its head version: the
successor lies above the suspension's writer epoch, so `CompleteResume` is never refused as retired. -/
theorem a_resume_from_a_suspension_serves_above_its_writer_epoch (identity : SuspensionId) (cut : Cut)
    (verified retired seated : Nat) :
    resume (.suspended identity cut verified none retired) none { position := cut.position, version := cut.version }
        (some (.sealed seated)) =
      .serving (max (max retired identity.writerEpoch) identity.writerEpoch + 1) seated
        (.live (.serving (max (max retired identity.writerEpoch) identity.writerEpoch)) none) ∧
      identity.writerEpoch < max (max retired identity.writerEpoch) identity.writerEpoch + 1 := by
  constructor
  · simp [resume, resumeIdentity, afterBegin, begin_from_suspended, afterSeat_sealed]
  · omega

/-- A resume retried while `Resuming` seats and serves at one past the epochs already retired. -/
theorem a_retried_resume_serves_above_the_retired_epochs (identity : SuspensionId) (retired : Nat)
    (expected : Expected) (seated : Nat) :
    resume (.resuming identity retired) none expected (some (.sealed seated)) =
      .serving (retired + 1) seated (.live (.serving retired) none) := by
  simp [resume, resumeIdentity, liveStep, afterBegin, afterSeat_sealed]

/-! ## Controls

Each control is the act with one ruling undone; the theorem exhibits the law it breaks. -/

namespace Controls

def identity : SuspensionId := { database := 1, writerEpoch := 5, retryKey := 9 }

/-- A suspension whose writer epoch (5) lies above its head version (3). -/
def lowCut : Cut := { position := 10, version := 3 }

def parked : Service := .suspended identity lowCut 10 none 0

def atHead : Expected := { position := 10, version := 3 }

/-- The park lands and the exact report fails. -/
def failingReport : Faults :=
  { coverReport := false, «seal» := some (.sealed 8), quarantine := false, postRecords := false, exactReport := true,
    hygiene := false }

/-- Mutation (before C1b): the tenancy is released only once the whole plan has succeeded. -/
def tenancyReleasedOnSuccess (kind : SealKind) (f : Faults) (t : Tenancy) : Tenancy :=
  if f.coverReport then t else
  match f.«seal» with
  | none => t
  | some .equivocated => if f.quarantine then t else .released
  | some (.sealed _) =>
    if kind.releasesTenancy && !f.postRecords && !f.exactReport && !f.hygiene then .released else t

theorem a_release_after_the_report_holds_a_seat_on_a_parked_database :
    tenancyReleasedOnSuccess .park failingReport .held = .held ∧
      tenancyAfter .park failingReport .held = .released := by
  constructor <;> first | decide | rfl

/-- Mutation (before C1a): retire through the head version and seat the head version plus one. -/
def resumeOnVersion (service : Service) (quarantine : Option Quarantine) (expected : Expected) (version : Nat)
    (seat : Option Sealed) : ResumeEnd :=
  match resumeIdentity service with
  | none => .refusedState
  | some _ =>
    match liveStep service quarantine (.beginResume expected version) with
    | .refused refusal => .refused refusal
    | .ok (.live (.resuming identity retired) q) =>
      match seat with
      | none => .seatFailed
      | some .equivocated => .seatEquivocated
      | some (.sealed seated) =>
        match liveStep (.resuming identity retired) q (.completeResume (version + 1)) with
        | .refused refusal => .refused refusal
        | .ok nextStanding => .serving (version + 1) seated nextStanding
    | .ok _ => .refusedState

theorem a_successor_from_the_head_version_is_refused_as_retired :
    resumeOnVersion parked none atHead 3 (some (.sealed 9)) = .refused (.epochRetired 5 4) ∧
      resume parked none atHead (some (.sealed 9)) = .serving 6 9 (.live (.serving 5) none) := by
  constructor <;> first | decide | rfl

/-- Mutation (before C1a): step `CompleteResume` and commit `Serving` before seating the successor. -/
def resumeCompletingFirst (service : Service) (quarantine : Option Quarantine) (expected : Expected)
    (seat : Option Sealed) : ResumeEnd :=
  match resumeIdentity service with
  | none => .refusedState
  | some identity =>
    match liveStep service quarantine (.beginResume expected identity.writerEpoch) with
    | .refused refusal => .refused refusal
    | .ok (.live (.resuming identity' retired) q) =>
      match liveStep (.resuming identity' retired) q (.completeResume (retired + 1)) with
      | .refused refusal => .refused refusal
      | .ok nextStanding => .serving (retired + 1) 0 nextStanding
    | .ok _ => .refusedState

theorem a_resume_completed_before_its_seat_serves_with_no_seated_writer :
    resumeCompletingFirst parked none atHead none = .serving 6 0 (.live (.serving 5) none) ∧
      resume parked none atHead none = .seatFailed := by
  constructor <;> first | decide | rfl

end Controls

end RTDB.Cell.StandingActs
