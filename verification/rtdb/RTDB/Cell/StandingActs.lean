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
- C1a: selection, seating and completion consume consecutive revisions.
  The selected seat must also clear the retired floor.
  A matching order can reopen the seat after a lost reply.

Production correspondence (`shells/standing.json`, the `rust/crates/cell/src/lifecycle/acts.rs` rules):
- `execute_seal_plan_locked`: `releases_tenancy` over `SealOp::{Park, End, DeclareLost}`, the cover report, `apply_seal`,
  the equivocation arm (`record_equivocation_quarantine`, which releases the tenancy last), the release
  (`tenancy.swap_state(TenancyState::Released)`, `prune_if_released`), then `write_post_seal_records`, the exact report
  and `run_hygiene`, each propagating its error (`tenancyAfter`, `planResult`);
- `LifecycleActs::suspend`: `BeginSuspend` then `CompleteSuspend` under one identity and cut, sealed by
  `SealOp::Park { next_standing: suspended }` (`suspendStanding`);
- `LifecycleActs::resume`: project the pending annex after BeginResume.
  Order represents the authenticated key, fingerprint and retry bytes together.
  A seat observation comes from the successful seal or the matching installed writer on retry.
  The finish observation comes from the conditional completion or its retained annex.
  Each observation pairs the seal revision with the writer epoch.
  Faithful storage, the CAS predecessor check, writer placement and exact cut authentication remain shell obligations.
  Naturals model representable revisions, with an explicit upper bound on completion.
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

/-- The selected parked revision already includes any floor-only advances.
The parked position still has to be covered by the verified erase prefix.
`successor` is the revision after the selection's own. -/
theorem begin_from_suspended (identity : SuspensionId) (cut : Cut) (verified retired : Nat)
    (covered : cut.position ≤ verified)
    (fresh : max retired identity.writerEpoch < cut.version + 2) :
    liveStep (.suspended identity cut verified none retired) none
        (.beginResume ⟨cut.position, cut.version⟩ identity.writerEpoch (cut.version + 2)) =
      .ok (.live (.resuming identity (max (max retired identity.writerEpoch) identity.writerEpoch)
        ⟨cut, verified, cut.version + 2⟩) none) := by
  have above : ¬ cut.version + 2 ≤ max (max retired identity.writerEpoch) identity.writerEpoch := by omega
  have fits : ¬ staleResume ⟨cut.position, cut.version⟩ cut verified := by simp [staleResume, covered]
  simp only [liveStep]
  rw [ite_eq_right fits, ite_eq_right above]

structure Selection where
  identity : SuspensionId
  retired : Nat
  cut : Cut
  verified : Nat
  order : Nat
  successor : Nat
  deriving DecidableEq

/-- Only the success projection. Neither a missing observation nor equivocation
supplies a landed seat. The same conditions apply after process replacement. -/
def resume (s : Selection) (order : Nat) (seat finish : Option (Sealed × Nat)) : Option Standing :=
  if order = s.order ∧ s.cut.position ≤ s.verified ∧ s.identity.writerEpoch ≤ s.retired ∧
      s.retired < s.successor ∧ s.successor = s.cut.version + 2 ∧ s.successor < 18446744073709551615 ∧
      seat = some (.sealed s.successor, s.successor) ∧
      finish = some (.sealed (s.successor + 1), s.successor) then
    match liveStep (.resuming s.identity s.retired ⟨s.cut, s.verified, s.successor⟩) none (.completeResume s.successor) with
    | .ok next => some next
    | .refused _ => none
  else none

theorem a_resume_serves_only_after_its_successor_is_seated
    (s : Selection) (order : Nat) (seat finish : Option (Sealed × Nat)) (next : Standing)
    (served : resume s order seat finish = some next) :
    order = s.order ∧ s.cut.position ≤ s.verified ∧ s.identity.writerEpoch ≤ s.retired ∧
      s.retired < s.successor ∧ s.successor = s.cut.version + 2 ∧
      seat = some (.sealed s.successor, s.successor) ∧
      finish = some (.sealed (s.cut.version + 3), s.successor) ∧
      next = .live (.serving s.retired) none := by
  unfold resume at served
  split at served
  · rename_i h
    obtain ⟨same, covered, retired, fresh, selected, _, landed, completed⟩ := h
    simp [liveStep] at served
    exact ⟨same, covered, retired, fresh, selected, landed,
      by rw [completed, selected], served.symm⟩
  · cases served

theorem a_retried_resume_serves_above_the_retired_epochs (s : Selection)
    (covered : s.cut.position ≤ s.verified) (retired : s.identity.writerEpoch ≤ s.retired)
    (fresh : s.retired < s.successor) (selected : s.successor = s.cut.version + 2)
    (room : s.successor < 18446744073709551615) :
    resume s s.order (some (.sealed s.successor, s.successor))
        (some (.sealed (s.successor + 1), s.successor)) =
      some (.live (.serving s.retired) none) := by
  unfold resume
  split
  · simp [liveStep]
  · rename_i refused
    exact False.elim (refused ⟨rfl, covered, retired, fresh, selected, room, rfl, rfl⟩)

/-- The fresh path selects from the observed cut, even when the retired
floor lies far below it. The retry projection consumes this same selection. -/
theorem a_resume_from_a_suspension_serves_above_its_writer_epoch
    (identity : SuspensionId) (cut : Cut) (verified retired order : Nat)
    (covered : cut.position ≤ verified)
    (fresh : max retired identity.writerEpoch < cut.version + 2)
    (room : cut.version + 2 < 18446744073709551615) :
    let floor := max (max retired identity.writerEpoch) identity.writerEpoch
    let selected : Selection := ⟨identity, floor, cut, verified, order, cut.version + 2⟩
    liveStep (.suspended identity cut verified none retired) none
        (.beginResume ⟨cut.position, cut.version⟩ identity.writerEpoch (cut.version + 2)) =
      .ok (.live (.resuming identity floor ⟨cut, verified, cut.version + 2⟩) none) ∧
    resume selected order (some (.sealed (cut.version + 2), cut.version + 2))
        (some (.sealed (cut.version + 3), cut.version + 2)) =
      some (.live (.serving floor) none) ∧ identity.writerEpoch < selected.successor := by
  intro floor selected
  have above : identity.writerEpoch ≤ floor := Nat.le_max_right _ _
  have unretired : floor < cut.version + 2 := by unfold floor; omega
  exact ⟨begin_from_suspended identity cut verified retired covered fresh,
    a_retried_resume_serves_above_the_retired_epochs selected covered above unretired rfl room,
    Nat.lt_of_le_of_lt above unretired⟩

theorem an_equivocated_seat_never_serves (s : Selection) (order epoch : Nat)
    (finish : Option (Sealed × Nat)) :
    resume s order (some (.equivocated, epoch)) finish = none := by simp [resume]

theorem a_failed_seat_never_serves (s : Selection) (order : Nat) (finish : Option (Sealed × Nat)) :
    resume s order none finish = none := by simp [resume]

/-- A caller can withdraw an order only until its first effect. -/
def mustContinue (begun asked : Bool) : Prop := begun = true ∨ asked = true

def sendOutstanding (prior unknown : Bool) : Prop := prior = true ∨ unknown = true

def markRefusal (prior marked : Bool) : Prop := marked = false ∧ prior = true

theorem a_later_refusal_preserves_the_doubt_of_either_send (prior unknown trail marked : Bool)
    (remembered : trail = true ↔ sendOutstanding prior unknown) :
    (marked = true ∨ markRefusal trail marked) ↔ marked = true ∨ prior = true ∨ unknown = true := by
  cases marked <;> simp [markRefusal, remembered, sendOutstanding]

#print axioms a_later_refusal_preserves_the_doubt_of_either_send

/-- A reply can discharge the last outstanding write only by ruling it out. -/
def openAfterReply (standing : Nat) (unwrote : Bool) : Prop :=
  standing ≠ 0 ∧ (unwrote = true → standing ≠ 1)

theorem a_second_write_keeps_the_order_open (standing : Nat) (other : 2 ≤ standing) (unwrote : Bool) :
    openAfterReply standing unwrote := by
  unfold openAfterReply
  constructor
  · omega
  · intro _
    omega

/-! ## Controls

Each control is the act with one ruling undone; the theorem exhibits the law it breaks. -/

namespace Controls

def identity : SuspensionId := { database := 1, writerEpoch := 5, retryKey := 9 }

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

private def selected : Selection := ⟨identity, 5, ⟨10, 21⟩, 10, 7, 23⟩

theorem equal_finish_does_not_replace_a_missing_transition :
    let finish := some (Sealed.sealed 24, 23)
    resume selected 7 (some (.sealed 23, 23)) finish = some (.live (.serving 5) none) ∧
    resume selected 7 none finish = none ∧
    resume selected 7 (some (.sealed 23, 6)) finish = none ∧
    resume selected 8 (some (.sealed 23, 23)) finish = none ∧
    resume { selected with cut := ⟨10, 20⟩ } 7 (some (.sealed 23, 23)) finish = none := by decide

end Controls

end RTDB.Cell.StandingActs
