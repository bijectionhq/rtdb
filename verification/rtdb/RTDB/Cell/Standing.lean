import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass C1: `Standing::step`, the per-database seal-gating state in the head annex (Pass C §3.1, §5; DEVIATIONS.md
Amendment 8).

Production correspondence (`shells/standing.json`):
- `rust/crates/cell-registers/src/standing/mod.rs`: `Standing`, `Service`, `StandingEvent`, `StandingRefusal`, `Standing::step`
  (`step`, `liveStep`) and `Service::requires_idle_parked`.
- `rust/crates/cell/src/lifecycle/acts.rs`: `LifecycleActs::suspend` (`BeginSuspend` then `CompleteSuspend`, sealed
  by a park, then the tenancy released) and `LifecycleActs::resume` (`BeginResume` with the caller's `expected_head`).

`StandingRefusal::Ended` is reachable only from an ended standing, so a live step's refusals are modelled by their own
type, `LiveRefusal`, and `step` lifts them. `StandingEvent::End` is `Event.finish`. Digests and identities are
naturals; a `SuspensionCut`'s time and frame digest are not read by `step` and are left out. `retired_move` and
`StandingEvent::RetireMove` are `Held` and `HeldEvent.retireMove`, around `step`: every event carries the field and no other
field depends on it. `StandingEvent::Restore` is `Event.restore`: the head of a restore replaces the head that an epoch wrote.
`unbound`, the mark of a birth that nobody was told of, is left out too: every event carries it, and `standing_step` proves that.
`ResumeBusy`, which a selected resume answers to most events, is left out: the model admits a floor
raise, a clearance and an `End` there, which production refuses. `ResumeSelection::ordered` is read here as
`retired < successor`, the part that `BeginResume` checks first and `Standing::decode` checks again.
-/

namespace RTDB.Cell.Standing

structure SuspensionId where
  database : Nat
  writerEpoch : Nat
  retryKey : Nat
  deriving DecidableEq

/-- `SuspensionCut`, as `step` reads it. -/
structure Cut where
  position : Nat
  version : Nat
  deriving DecidableEq

/-- `ExpectedHead`. -/
structure Expected where
  position : Nat
  version : Nat
  deriving DecidableEq

/-- Only the logical version obtained from the observed frame can witness the time of a terminal cut. -/
def terminalVersion (translated : Option Nat) (expected : Nat) : Prop :=
  translated = some expected

/-- Opening the parked history also needs the exact revision of the Cold register. -/
def parkedRevision (cold : Bool) (seen expected : Nat) : Prop :=
  cold = true ∧ seen = expected

theorem terminal_observations_are_unique (cold : Bool) (seen first second : Nat)
    (translated : Option Nat) (one two : Nat)
    (a : parkedRevision cold seen first) (b : parkedRevision cold seen second)
    (x : terminalVersion translated one) (y : terminalVersion translated two) :
    first = second ∧ one = two := by
  unfold parkedRevision at a b
  unfold terminalVersion at x y
  exact ⟨a.2.symm.trans b.2, Option.some.inj (x.symm.trans y)⟩

/-- `ResumeSelection`, as `step` reads it: the parked cut that it resumes from and the epoch chosen for its writer. -/
structure Selected where
  cut : Cut
  verifiedThrough : Nat
  successor : Nat
  deriving DecidableEq

/-- A resume carries the same fence and exactly the cut and verified prefix that its caller observed. -/
def selectionMatches (sameFence : Bool) (cut : Cut) (verified : Nat) (expected : Expected) (held : Nat) : Prop :=
  sameFence = true ∧ cut.version = expected.version ∧ cut.position = expected.position ∧ verified = held

theorem selection_determines_the_observed_cut (sameFence : Bool) (cut : Cut) (verified : Nat)
    (expected : Expected) (held : Nat) (h : selectionMatches sameFence cut verified expected held) :
    cut = ⟨expected.position, expected.version⟩ ∧ verified = held := by
  rcases h with ⟨_, version, position, hprefix⟩
  cases cut
  simp_all

inductive Service where
  | serving (retiredThrough : Nat)
  | suspending (identity : SuspensionId) (cut : Cut) (retiredThrough : Nat)
  | suspended (identity : SuspensionId) (cut : Cut) (verifiedThrough : Nat) (nonEraseAt : Option Nat)
      (retiredThrough : Nat)
  | resuming (identity : SuspensionId) (retiredThrough : Nat) (selected : Selected)
  deriving DecidableEq

structure Quarantine where
  evidence : Nat
  verifiedThrough : Option Nat
  deriving DecidableEq

inductive Decision where
  | dropped (endPosition : Nat)
  | sealed (endPosition : Nat)
  | moved (endPosition : Nat)
  | lost (endPosition : Nat)
  deriving DecidableEq

def Decision.isSealed : Decision → Bool
  | .sealed _ => true
  | _ => false

inductive Standing where
  | live (service : Service) (quarantine : Option Quarantine)
  | ended (decision : Decision)
  deriving DecidableEq

inductive Event where
  | beginSuspend (identity : SuspensionId) (cut : Cut)
  | completeSuspend (identity : SuspensionId) (cut : Cut)
  | eraseWhileSuspended (expected : Expected) (nextCut : Cut) (writerEpoch : Nat) (nonEraseAt : Option Nat)
  | raiseFloor (nextVersion : Nat)
  | poolMove (nextVersion : Nat)
  | restore (replacedEpoch : Nat)
  | beginResume (expected : Expected) (retireThrough successor : Nat)
  | completeResume (successorEpoch : Nat)
  | recordQuarantine (mark : Quarantine)
  | quarantineUnseatedResume (mark : Quarantine) (nextVersion : Nat)
  | withdrawResume (nextVersion : Nat)
  | verifyQuarantine (verifiedThrough : Nat)
  | clearQuarantine
  | finish (decision : Decision)

/-- The events that move a parked head while suspended (Amendment 8). -/
def Event.movesParkedHead : Event → Bool
  | .eraseWhileSuspended _ _ _ _ => true
  | .raiseFloor _ => true
  | .poolMove _ => true
  | _ => false

/-- `StandingRefusal` without `Ended`. -/
inductive LiveRefusal where
  | quarantined
  | invalidState
  | headMismatch (currentHead currentVersion : Nat) (identity : SuspensionId)
  | nonEraseObserved (position : Nat)
  | epochRetired (retiredThrough attempted : Nat)
  deriving DecidableEq

inductive Refusal where
  | ended (decision : Decision)
  | live (refusal : LiveRefusal)
  deriving DecidableEq

/-- `Standing::step`'s `Result<Standing, R>`: a live step refuses with `R = LiveRefusal`, `step` with `R = Refusal`. -/
inductive Outcome (R : Type) where
  | ok (next : Standing)
  | refused (refusal : R)
  deriving DecidableEq

def Outcome.lift : Outcome LiveRefusal → Outcome Refusal
  | .ok next => .ok next
  | .refused refusal => .refused (.live refusal)

def Outcome.accepted {R : Type} : Outcome R → Bool
  | .ok _ => true
  | .refused _ => false

def Service.identity : Service → Option SuspensionId
  | .serving _ => none
  | .suspending identity _ _ => some identity
  | .suspended identity _ _ _ _ => some identity
  | .resuming identity _ _ => some identity

/-- The highest writer epoch that may serve no more. -/
def Service.retiredThrough : Service → Nat
  | .serving retired => retired
  | .suspending _ _ retired => retired
  | .suspended _ _ _ _ retired => retired
  | .resuming _ retired _ => retired

/-- What `ResumeSelection::ordered` keeps of a selected resume, whose epoch stands above every retired one. -/
def Service.ordered : Service → Prop
  | .resuming _ retired selected => retired < selected.successor
  | _ => True

/-- `Service::requires_idle_parked`: no idle seat or writer may be held. -/
def Service.requiresIdleParked : Service → Bool
  | .suspended _ _ _ _ _ => true
  | _ => false

/-- A floor raise or pool move: the head version advances, the identity and the cut's position stay. -/
def moveVersion : Service → Nat → Service
  | .serving retired, _ => .serving retired
  | .suspending identity cut retired, v => .suspending identity { cut with version := v } retired
  | .suspended identity cut verified nonErase retired, v =>
    .suspended identity { cut with version := v } verified nonErase retired
  | .resuming identity retired selected, _ => .resuming identity retired selected

/-- The service under a new mark. A selected resume whose writer was seated is over: its seat is retired, and the suspension
does not come back, because that writer may have written past the parked cut. Every other service stays. -/
def Service.marked : Service → Service
  | .resuming _ _ selected => .serving selected.successor
  | service => service

def mergeNonErase : Option Nat → Option Nat → Option Nat
  | some a, some b => some (min a b)
  | some a, none => some a
  | none, b => b

/-- The verified prefix after an erase: a record that did more than erase stops it where it is. -/
def verifiedAfter (verified position : Nat) : Option Nat → Nat
  | none => max verified position
  | some _ => verified

/-- The `expected_head` CAS fails. -/
def mismatched (expected : Expected) (cut : Cut) : Prop :=
  expected.position ≠ cut.position ∨ expected.version ≠ cut.version

instance (expected : Expected) (cut : Cut) : Decidable (mismatched expected cut) := by
  unfold mismatched
  exact inferInstance

/-- The head that a resume saw is not the parked one, or the parked cut is not verified. Floor and annex revisions advance
the version alone, so a later version still names the cut. -/
def staleResume (expected : Expected) (cut : Cut) (verified : Nat) : Prop :=
  expected.position ≠ cut.position ∨ expected.version < cut.version ∨ verified < expected.position

instance (expected : Expected) (cut : Cut) (verified : Nat) : Decidable (staleResume expected cut verified) := by
  unfold staleResume
  exact inferInstance

/-- `Standing::step` on `Standing::Live { service, quarantine }`. The link area `parked_step` binds the suspended arms of
`eraseWhileSuspended` and `beginResume` to `standing/parked_step.rs`. -/
def liveStep (service : Service) (quarantine : Option Quarantine) : Event → Outcome LiveRefusal
  | .beginSuspend identity cut =>
    match service with
    | .serving retired => .ok (.live (.suspending identity cut retired) quarantine)
    | .suspending existing c retired =>
      if existing = identity then .ok (.live (.suspending existing c retired) quarantine) else .refused .invalidState
    | _ => .refused .invalidState
  | .completeSuspend identity cut =>
    match service with
    | .suspending existing _ retired =>
      if existing = identity then .ok (.live (.suspended identity cut cut.position none retired) quarantine)
      else .refused .invalidState
    | .suspended existing c verified nonErase retired =>
      if existing = identity then .ok (.live (.suspended existing c verified nonErase retired) quarantine)
      else .refused .invalidState
    | _ => .refused .invalidState
  | .eraseWhileSuspended expected nextCut writerEpoch nonEraseAt =>
    match service with
    | .suspended identity cut verified nonErase retired =>
      if mismatched expected cut then .refused (.headMismatch cut.position cut.version identity)
      else if nextCut.position < cut.position ∨ nextCut.version ≤ cut.version then .refused .invalidState
      else .ok (.live (.suspended identity nextCut
        (verifiedAfter verified nextCut.position (mergeNonErase nonErase nonEraseAt))
        (mergeNonErase nonErase nonEraseAt) (max retired writerEpoch)) quarantine)
    | _ => .refused .invalidState
  | .raiseFloor v => .ok (.live (moveVersion service v) quarantine)
  | .poolMove v => .ok (.live (moveVersion service v) quarantine)
  | .restore replaced =>
    match service with
    | .serving retired => .ok (.live (.serving retired) quarantine)
    | .suspended _ _ _ _ retired => .ok (.live (.serving (max retired replaced)) quarantine)
    | _ => .refused .invalidState
  | .beginResume expected retireThrough successor =>
    match quarantine with
    | some _ => .refused .quarantined
    | none =>
      match service with
      | .suspended identity cut verified nonErase retired =>
        match nonErase with
        | some p => .refused (.nonEraseObserved p)
        | none =>
          if staleResume expected cut verified then .refused (.headMismatch cut.position cut.version identity)
          else if successor ≤ max (max retired retireThrough) identity.writerEpoch then
            .refused (.epochRetired (max (max retired retireThrough) identity.writerEpoch) successor)
          else .ok (.live (.resuming identity (max (max retired retireThrough) identity.writerEpoch)
            ⟨{ cut with version := expected.version }, verified, successor⟩) none)
      | _ => .refused .invalidState
  | .completeResume successor =>
    match quarantine with
    | some _ => .refused .quarantined
    | none =>
      match service with
      | .resuming _ retired selected =>
        if successor = selected.successor then .ok (.live (.serving retired) none) else .refused .invalidState
      | _ => .refused .invalidState
  | .recordQuarantine mark => .ok (.live service.marked (some (quarantine.getD mark)))
  | .quarantineUnseatedResume mark nextVersion =>
    match service with
    | .resuming identity retired selected =>
      .ok (.live (.suspended identity { selected.cut with version := nextVersion } selected.verifiedThrough none retired)
        (some (quarantine.getD mark)))
    | _ => .refused .invalidState
  | .withdrawResume nextVersion =>
    match service with
    | .resuming identity retired selected =>
      .ok (.live (.suspended identity { selected.cut with version := nextVersion } selected.verifiedThrough none retired) quarantine)
    | _ => .refused .invalidState
  | .verifyQuarantine verifiedThrough =>
    match quarantine with
    | some existing =>
      .ok (.live service (some {
        evidence := existing.evidence
        verifiedThrough := some (match existing.verifiedThrough with
          | none => verifiedThrough
          | some v => max v verifiedThrough) }))
    | none => .refused .invalidState
  | .clearQuarantine => .ok (.live service none)
  | .finish decision =>
    if quarantine.isSome && decision.isSealed then .refused .quarantined else .ok (.ended decision)

/-- `Standing::step`. -/
def step : Standing → Event → Outcome Refusal
  | .ended decision, _ => .refused (.ended decision)
  | .live service quarantine, event => (liveStep service quarantine event).lift

/-! ## Laws -/

/-- `Ended` is terminal: every event is refused with the ended decision. -/
theorem an_ended_standing_refuses_every_event (decision : Decision) (event : Event) :
    step (.ended decision) event = .refused (.ended decision) := rfl

/-- `step` is total over `Live`: every event is answered by a live outcome, never by the ended refusal. -/
theorem a_live_standing_answers_every_event_by_its_live_step (service : Service) (quarantine : Option Quarantine)
    (event : Event) (decision : Decision) :
    step (.live service quarantine) event = (liveStep service quarantine event).lift ∧
      step (.live service quarantine) event ≠ .refused (.ended decision) := by
  refine ⟨rfl, ?_⟩
  cases h : liveStep service quarantine event <;> simp [step, h, Outcome.lift]

/-- Only an `End` seal ends a live standing, and with its own decision. -/
theorem only_an_end_seal_ends (service : Service) (quarantine : Option Quarantine) (event : Event)
    (decision : Decision) (h : liveStep service quarantine event = .ok (.ended decision)) :
    event = .finish decision := by
  cases event <;> cases service <;> simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;>
    (try cases h) <;> rfl

/-- A quarantine blocks a terminal seal. -/
theorem a_quarantine_blocks_a_terminal_seal (service : Service) (mark : Quarantine) (decision : Decision)
    (sealing : decision.isSealed = true) :
    liveStep service (some mark) (.finish decision) = .refused .quarantined := by
  simp [liveStep, sealing]

/-- A quarantine blocks a resume. -/
theorem a_quarantine_blocks_a_resume (service : Service) (mark : Quarantine) (expected : Expected)
    (retireThrough successor : Nat) :
    liveStep service (some mark) (.beginResume expected retireThrough successor) = .refused .quarantined := by
  simp [liveStep]

/-- The selected direct successor comes from the exact-version Hot CAS
or the direct continuation observed on retry. An interrupted or refused
installation supplies no revision. The CAS cannot borrow a later roll. -/
def clearAfterRoll (verified : Standing) (successor : Option Nat) (read : Nat × Standing) :
    Option (Nat × Outcome Refusal) :=
  if successor = some read.1 ∧ read.2 = verified then some (read.1, step read.2 .clearQuarantine) else none

theorem clearance_uses_verified_read (verified installed : Standing) (revision expected : Nat)
    (successor : Option Nat) (out : Outcome Refusal)
    (issued : clearAfterRoll verified successor (revision, installed) = some (expected, out)) :
    successor = some expected ∧ installed = verified ∧ expected = revision ∧ out = step verified .clearQuarantine := by
  by_cases same : successor = some revision ∧ installed = verified
  · rcases same with ⟨rfl, rfl⟩
    simp [clearAfterRoll] at issued
    exact ⟨congrArg some issued.1, rfl, issued.1.symm, issued.2.symm⟩
  · simp [clearAfterRoll, same] at issued

theorem interrupted_roll_cannot_clear (verified : Standing) (read : Nat × Standing) :
    clearAfterRoll verified none read = none := by simp [clearAfterRoll]

example : clearAfterRoll (.live (.serving 0) (some ⟨1, some 10⟩)) (some 7)
    (7, .live (.serving 0) (some ⟨2, some 10⟩)) = none := by decide

example (q : Standing) : clearAfterRoll q (some 7) (8, q) = none := by simp [clearAfterRoll]

/-- The order fixes the observed revision and incident.
The keeper-selected End supplies the successor revision, reopened digest and held position. -/
def heldDrop (service : Service) (mark : Quarantine) (revision held : Nat)
    (order : Nat × Nat) (selected : Option (Nat × Nat × Nat)) : Option (Outcome Refusal) :=
  if order = (revision, mark.evidence) ∧ selected = some (revision + 1, mark.evidence, held) then
    some (step (.live service (some mark)) (.finish (.dropped held)))
  else none

theorem held_drop_exact (service : Service) (mark : Quarantine) (revision held : Nat)
    (order : Nat × Nat) (selected : Option (Nat × Nat × Nat)) (out : Outcome Refusal) :
    heldDrop service mark revision held order selected = some out ↔
      order = (revision, mark.evidence) ∧ selected = some (revision + 1, mark.evidence, held) ∧
        out = .ok (.ended (.dropped held)) := by
  unfold heldDrop
  split
  · rename_i h
    constructor
    · intro issued
      exact ⟨h.1, h.2, (Option.some.inj issued).symm⟩
    · rintro ⟨_, _, rfl⟩
      rfl
  · rename_i h
    constructor
    · intro issued
      cases issued
    · intro result
      exact False.elim (h ⟨result.1, result.2.1⟩)

theorem held_drop_without_selection (service : Service) (mark : Quarantine) (revision held : Nat)
    (order : Nat × Nat) : heldDrop service mark revision held order none = none := by simp [heldDrop]

example : heldDrop (.serving 0) ⟨2, none⟩ 7 10 (7, 1) (some (8, 2, 10)) = none := by decide
example : heldDrop (.serving 0) ⟨1, none⟩ 7 10 (7, 1) (some (8, 1, 10)) =
    some (.ok (.ended (.dropped 10))) := by decide

/-- The selected control is read from the observed End after a lost reply.
`decode` opens those bytes against that checked head, returning predecessor,
incident, complete batch identity and cut. No premise says it succeeds. -/
def heldReadback (service : Service) (mark : Quarantine) (revision held batch observed : Nat)
    (order : Nat × Nat) (sent : List UInt8) (selected : Option (List UInt8))
    (decode : List UInt8 → Option (Nat × Nat × Nat × Nat)) : Option (Outcome Refusal) :=
  match selected with
  | none => none
  | some bytes =>
    if bytes = sent then
      match decode bytes with
      | none => none
      | some (prior, incident, opened, cut) =>
        if prior = revision ∧ opened = batch then
          heldDrop service mark revision held order (some (observed, incident, cut))
        else none
    else none

theorem held_readback_exact (service : Service) (mark : Quarantine) (revision held batch observed : Nat)
    (order : Nat × Nat) (sent : List UInt8) (selected : Option (List UInt8))
    (decode : List UInt8 → Option (Nat × Nat × Nat × Nat)) (out : Outcome Refusal)
    (won : heldReadback service mark revision held batch observed order sent selected decode = some out) :
    selected = some sent ∧ observed = revision + 1 ∧ order = (revision, mark.evidence) ∧
    decode sent = some (revision, mark.evidence, batch, held) ∧ out = .ok (.ended (.dropped held)) := by
  cases selected with
  | none => simp [heldReadback] at won
  | some bytes =>
    by_cases same : bytes = sent
    · subst bytes
      cases h : decode sent with
      | none => simp [heldReadback, h] at won
      | some value =>
        rcases value with ⟨prior, incident, opened, cut⟩
        by_cases matchesOrder : prior = revision ∧ opened = batch
        · simp [heldReadback, h, matchesOrder] at won
          obtain ⟨rfl, rfl⟩ := matchesOrder
          obtain ⟨ordered, exactCut, result⟩ := (held_drop_exact _ _ _ _ _ _ _).mp won
          simp only [Option.some.injEq, Prod.mk.injEq] at exactCut
          obtain ⟨rfl, rfl, rfl⟩ := exactCut
          exact ⟨rfl, rfl, ordered, by simp [h], result⟩
        · simp [heldReadback, h, matchesOrder] at won
    · simp [heldReadback, same] at won

example (decode : List UInt8 → Option (Nat × Nat × Nat × Nat)) :
    heldReadback (.serving 0) ⟨1, none⟩ 7 10 3 8 (7, 1) [1] (some [2]) decode = none := by
  have diff : ([2] : List UInt8) ≠ [1] := by decide
  simp [heldReadback, diff]

example : heldReadback (.serving 0) ⟨1, none⟩ 7 10 3 8 (7, 1) [1] (some [1])
    (fun _ => some (7, 1, 4, 10)) = none := by decide

/-- Only an operator clearance lifts a quarantine. -/
theorem only_a_clearance_lifts_a_quarantine (service service' : Service) (mark : Quarantine) (event : Event)
    (h : liveStep service (some mark) event = .ok (.live service' none)) : event = .clearQuarantine := by
  cases event <;> cases service <;> simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;>
    (try cases h) <;> rfl

/-- Suspending then completing the suspension of a serving database parks it, holding no idle seat. -/
theorem a_suspension_parks_a_serving_database (retired : Nat) (quarantine : Option Quarantine)
    (identity : SuspensionId) (cut : Cut) :
    liveStep (.serving retired) quarantine (.beginSuspend identity cut) =
        .ok (.live (.suspending identity cut retired) quarantine) ∧
      liveStep (.suspending identity cut retired) quarantine (.completeSuspend identity cut) =
        .ok (.live (.suspended identity cut cut.position none retired) quarantine) ∧
      (Service.suspended identity cut cut.position none retired).requiresIdleParked = true := by
  simp [liveStep, Service.requiresIdleParked]

/-- Only a suspended service requires the database to hold no idle seat or writer. -/
theorem only_a_suspended_service_is_idle_parked (service : Service) (h : service.requiresIdleParked = true) :
    ∃ identity cut verified nonErase retired, service = .suspended identity cut verified nonErase retired := by
  cases service with
  | suspended identity cut verified nonErase retired => exact ⟨identity, cut, verified, nonErase, retired, rfl⟩
  | serving _ => simp [Service.requiresIdleParked] at h
  | suspending _ _ _ => simp [Service.requiresIdleParked] at h
  | resuming _ _ _ => simp [Service.requiresIdleParked] at h

/-- A suspension keeps its identity through every admitted event while suspended but a restore, which ends it. -/
theorem a_suspension_keeps_its_identity (identity : SuspensionId) (cut : Cut) (verified : Nat)
    (nonErase : Option Nat) (retired : Nat) (quarantine : Option Quarantine) (event : Event) (service' : Service)
    (quarantine' : Option Quarantine) (stays : ∀ replaced, event ≠ .restore replaced)
    (h : liveStep (.suspended identity cut verified nonErase retired) quarantine event =
      .ok (.live service' quarantine')) :
    service'.identity = some identity := by
  cases event <;> simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;> (try cases h) <;>
    first | exact absurd rfl (stays _) | simp [Service.identity]

/-- A restore ends a suspension, keeps its quarantine, and retires the epoch that wrote the replaced head beside every
epoch retired before. -/
theorem a_restore_ends_a_suspension_and_retires_the_epoch_it_replaced (identity : SuspensionId) (cut : Cut)
    (verified : Nat) (nonErase : Option Nat) (retired : Nat) (quarantine : Option Quarantine) (replaced : Nat) :
    liveStep (.suspended identity cut verified nonErase retired) quarantine (.restore replaced) =
        .ok (.live (.serving (max retired replaced)) quarantine) ∧
      retired ≤ max retired replaced ∧ replaced ≤ max retired replaced :=
  ⟨rfl, Nat.le_max_left _ _, Nat.le_max_right _ _⟩

/-- A restore of a serving database keeps its standing. -/
theorem a_restore_keeps_a_serving_standing (retired : Nat) (quarantine : Option Quarantine) (replaced : Nat) :
    liveStep (.serving retired) quarantine (.restore replaced) = .ok (.live (.serving retired) quarantine) := rfl

/-- A database between serving and suspended admits no restore. -/
theorem a_restore_waits_for_a_pending_suspension_or_resume (identity : SuspensionId) (cut : Cut) (retired : Nat)
    (selected : Selected)
    (quarantine : Option Quarantine) (replaced : Nat) :
    liveStep (.suspending identity cut retired) quarantine (.restore replaced) = .refused .invalidState ∧
      liveStep (.resuming identity retired selected) quarantine (.restore replaced) = .refused .invalidState := ⟨rfl, rfl⟩

/-- No event lets a retired epoch serve again. -/
theorem no_event_lowers_the_retired_epoch (service service' : Service) (quarantine quarantine' : Option Quarantine)
    (event : Event) (held : service.ordered) (h : liveStep service quarantine event = .ok (.live service' quarantine')) :
    service.retiredThrough ≤ service'.retiredThrough := by
  cases event <;> cases service <;> simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;>
    (try cases h) <;> first | exact Nat.le_refl _ | exact Nat.le_of_lt held |
      (simp only [Service.retiredThrough]; omega)

/-- Every event keeps a selected resume above the retired epochs, so the law before this one holds along every run. -/
theorem every_event_keeps_a_resume_ordered (service service' : Service) (quarantine quarantine' : Option Quarantine)
    (event : Event) (held : service.ordered) (h : liveStep service quarantine event = .ok (.live service' quarantine')) :
    service'.ordered := by
  cases event <;> cases service <;> simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;>
    (try cases h) <;> first | exact trivial | exact held | (simp only [Service.ordered]; omega)

/-- While suspended, the parked head moves only by an ordered erase, a restorable-floor raise or a pool move. -/
theorem a_parked_head_moves_only_by_erase_floor_raise_or_pool_move (identity : SuspensionId) (cut : Cut)
    (verified : Nat) (nonErase : Option Nat) (retired : Nat) (quarantine : Option Quarantine) (event : Event)
    (identity' : SuspensionId) (cut' : Cut) (verified' : Nat) (nonErase' : Option Nat) (retired' : Nat)
    (quarantine' : Option Quarantine)
    (h : liveStep (.suspended identity cut verified nonErase retired) quarantine event =
      .ok (.live (.suspended identity' cut' verified' nonErase' retired') quarantine')) :
    cut' = cut ∨ event.movesParkedHead = true := by
  cases event <;> simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;> (try cases h) <;>
    simp [Event.movesParkedHead]

/-- A floor raise and a pool move are admitted while suspended; they keep the identity and the cut's position and
advance the head version. -/
theorem a_floor_raise_or_pool_move_keeps_the_suspension (identity : SuspensionId) (cut : Cut) (verified : Nat)
    (nonErase : Option Nat) (retired : Nat) (quarantine : Option Quarantine) (v : Nat) :
    liveStep (.suspended identity cut verified nonErase retired) quarantine (.raiseFloor v) =
        .ok (.live (.suspended identity { cut with version := v } verified nonErase retired) quarantine) ∧
      liveStep (.suspended identity cut verified nonErase retired) quarantine (.poolMove v) =
        .ok (.live (.suspended identity { cut with version := v } verified nonErase retired) quarantine) := by
  constructor <;> rfl

/-- An erase while suspended with a stale `expected_head` returns the current head, its version and the suspension
identity. -/
theorem a_stale_erase_returns_the_current_head_and_identity (identity : SuspensionId) (cut : Cut) (verified : Nat)
    (nonErase : Option Nat) (retired : Nat) (quarantine : Option Quarantine) (expected : Expected) (nextCut : Cut)
    (writerEpoch : Nat) (nonEraseAt : Option Nat) (stale : mismatched expected cut) :
    liveStep (.suspended identity cut verified nonErase retired) quarantine
        (.eraseWhileSuspended expected nextCut writerEpoch nonEraseAt) =
      .refused (.headMismatch cut.position cut.version identity) := by
  simp only [liveStep]
  rw [ite_eq_left stale]

/-- An erase while suspended is admitted only at the current head and version. -/
theorem an_admitted_erase_names_the_current_head (identity : SuspensionId) (cut : Cut) (verified : Nat)
    (nonErase : Option Nat) (retired : Nat) (quarantine : Option Quarantine) (expected : Expected) (nextCut : Cut)
    (writerEpoch : Nat) (nonEraseAt : Option Nat) (next : Standing)
    (h : liveStep (.suspended identity cut verified nonErase retired) quarantine
      (.eraseWhileSuspended expected nextCut writerEpoch nonEraseAt) = .ok next) :
    expected.position = cut.position ∧ expected.version = cut.version := by
  simp only [liveStep] at h
  split at h
  · cases h
  · rename_i fresh
    unfold mismatched at fresh
    exact ⟨by omega, by omega⟩

/-- A record that did more than erase stops the verified prefix for good, so no later erase makes a resume possible. -/
theorem a_recorded_non_erase_keeps_the_verified_prefix (verified position first : Nat) (found : Option Nat) :
    verifiedAfter verified position (mergeNonErase (some first) found) = verified ∧
      mergeNonErase (some first) found ≠ none := by
  cases found <;> exact ⟨rfl, fun absent => nomatch absent⟩

/-- A resume with a stale `expected_head` returns the current head, its version and the suspension identity. -/
theorem a_stale_resume_returns_the_current_head_and_identity (identity : SuspensionId) (cut : Cut) (verified : Nat)
    (retired : Nat) (expected : Expected) (retireThrough successor : Nat) (stale : staleResume expected cut verified) :
    liveStep (.suspended identity cut verified none retired) none (.beginResume expected retireThrough successor) =
      .refused (.headMismatch cut.position cut.version identity) := by
  simp only [liveStep]
  rw [ite_eq_left stale]

/-- A resume is admitted only at the parked position, at its version or a later one, and only over a verified cut. -/
theorem an_admitted_resume_names_the_current_head (identity : SuspensionId) (cut : Cut) (verified : Nat)
    (retired : Nat) (expected : Expected) (retireThrough successor : Nat) (next : Standing)
    (h : liveStep (.suspended identity cut verified none retired) none (.beginResume expected retireThrough successor) =
      .ok next) :
    expected.position = cut.position ∧ cut.version ≤ expected.version ∧ expected.position ≤ verified := by
  simp only [liveStep] at h
  split at h
  · cases h
  · rename_i fresh
    unfold staleResume at fresh
    exact ⟨by omega, by omega, by omega⟩

/-- A non-erase record past the suspension fence refuses the resume. -/
theorem a_non_erase_record_refuses_the_resume (identity : SuspensionId) (cut : Cut) (verified : Nat) (p : Nat)
    (retired : Nat) (expected : Expected) (retireThrough successor : Nat) :
    liveStep (.suspended identity cut verified (some p) retired) none (.beginResume expected retireThrough successor) =
      .refused (.nonEraseObserved p) := by
  simp [liveStep]

/-- A resume selects only a writer epoch above every retired one, and keeps the parked cut that it starts from. -/
theorem a_resume_selects_only_above_the_retired_epochs (identity : SuspensionId) (cut : Cut) (verified retired : Nat)
    (expected : Expected) (retireThrough successor : Nat) (next : Standing)
    (h : liveStep (.suspended identity cut verified none retired) none (.beginResume expected retireThrough successor) =
      .ok next) :
    ∃ floor, next = .live (.resuming identity floor ⟨{ cut with version := expected.version }, verified, successor⟩) none ∧
      retired ≤ floor ∧
      retireThrough ≤ floor ∧ identity.writerEpoch ≤ floor ∧ floor < successor := by
  simp only [liveStep] at h
  split at h
  · cases h
  · split at h
    · cases h
    · rename_i above
      cases h
      exact ⟨_, rfl, by omega, by omega, by omega, by omega⟩

/-- A resume completes only with the epoch it selected, and never under a mark. -/
theorem a_resume_completes_only_with_its_selected_successor (identity : SuspensionId) (retired : Nat)
    (selected : Selected) (quarantine : Option Quarantine) (successor : Nat) (next : Standing)
    (h : liveStep (.resuming identity retired selected) quarantine (.completeResume successor) = .ok next) :
    quarantine = none ∧ successor = selected.successor ∧ next = .live (.serving retired) none := by
  cases quarantine with
  | some mark => simp [liveStep] at h
  | none =>
    simp only [liveStep] at h
    split at h
    · rename_i same
      cases h
      exact ⟨rfl, same, rfl⟩
    · cases h

/-! ## A mark over a selected resume -/

/-- **A mark ends a resume whose writer was seated.** The epoch of that writer is retired with it, so after the clearance the
database serves again under a later epoch only, and no retry of the resume completes. -/
theorem a_mark_retires_a_seated_resume (identity : SuspensionId) (retired : Nat) (selected : Selected)
    (quarantine : Option Quarantine) (mark : Quarantine) :
    liveStep (.resuming identity retired selected) quarantine (.recordQuarantine mark) =
        .ok (.live (.serving selected.successor) (some (quarantine.getD mark))) ∧
      liveStep (.serving selected.successor) (some (quarantine.getD mark)) .clearQuarantine =
        .ok (.live (.serving selected.successor) none) ∧
      ∀ successor, liveStep (.serving selected.successor) none (.completeResume successor) = .refused .invalidState :=
  ⟨rfl, rfl, fun _ => rfl⟩

/-- A mark over a resume whose writer was not seated gives the suspension back: its identity, its position and what it
retired, at the head version that the mark wrote. -/
theorem a_mark_before_the_seat_keeps_the_suspension (identity : SuspensionId) (retired version : Nat)
    (selected : Selected) (quarantine : Option Quarantine) (mark : Quarantine) :
    liveStep (.resuming identity retired selected) quarantine (.quarantineUnseatedResume mark version) =
      .ok (.live (.suspended identity ⟨selected.cut.position, version⟩ selected.verifiedThrough none retired)
        (some (quarantine.getD mark))) := rfl

/-- **A resume that seated no writer can be taken back, and the database can then be ended.** The suspension stands again with
its identity and its position, and every decision that ends a database is admitted over it. -/
theorem a_withdrawn_resume_gives_the_suspension_back (identity : SuspensionId) (retired version : Nat)
    (selected : Selected) (decision : Decision) :
    liveStep (.resuming identity retired selected) none (.withdrawResume version) =
        .ok (.live (.suspended identity ⟨selected.cut.position, version⟩ selected.verifiedThrough none retired) none) ∧
      liveStep (.suspended identity ⟨selected.cut.position, version⟩ selected.verifiedThrough none retired) none
        (.finish decision) = .ok (.ended decision) :=
  ⟨rfl, by simp [liveStep]⟩

/-- What `Standing::decode` requires of a sealed standing: no resume stays selected under a mark. The register refuses every
other seal over a selected resume, so such a database could be neither dropped nor cleared. -/
def Service.unmarkedResume : Service → Option Quarantine → Prop
  | .resuming _ _ _, some _ => False
  | _, _ => True

theorem no_step_leaves_a_resume_under_a_mark (service service' : Service) (quarantine quarantine' : Option Quarantine)
    (event : Event) (held : service.unmarkedResume quarantine)
    (h : liveStep service quarantine event = .ok (.live service' quarantine')) : service'.unmarkedResume quarantine' := by
  cases quarantine <;> cases service <;> (try exact False.elim held) <;> cases event <;>
    simp only [liveStep, moveVersion, Service.marked] at h <;> (repeat' split at h) <;> (try cases h) <;>
    simp [Service.unmarkedResume]

/-! ## A refused move -/

/-- A standing with `retired_move`, the last move that a desk refused here. -/
structure Held where
  standing : Standing
  retiredMove : Option Nat
  deriving DecidableEq

inductive HeldEvent where
  | of (event : Event)
  /-- `fenced` is the move whose fence the head selects. -/
  | retireMove (id : Nat) (fenced : Option Nat)

/-- `lawful_step::retires`. -/
def retires (quarantined : Bool) (named : Nat) : Option Nat → Bool
  | some held => decide (held = named) && !quarantined
  | none => quarantined

/-- `Standing::step` with the field. `retired_move: *retired_move` stands in every arm but the one of `RetireMove`. -/
def stepHeld (held : Held) : HeldEvent → Except Refusal Held
  | .of event =>
    match step held.standing event with
    | .ok next => .ok ⟨next, held.retiredMove⟩
    | .refused refusal => .error refusal
  | .retireMove id fenced =>
    match held.standing with
    | .ended decision => .error (.ended decision)
    | .live service mark =>
      if retires mark.isSome id fenced = true then .ok ⟨.live service mark, some id⟩ else .error (.live .invalidState)

/-- **A refusal outlives its quarantine.** No event but another refusal changes the mark, the clearance included. -/
theorem every_other_event_keeps_the_refusal {held next : Held} {event : Event}
    (accepted : stepHeld held (.of event) = .ok next) : next.retiredMove = held.retiredMove := by
  simp only [stepHeld] at accepted
  split at accepted
  · cases accepted
    rfl
  · cases accepted

theorem a_clearance_keeps_the_refusal (service : Service) (mark : Quarantine) (id : Nat) :
    stepHeld ⟨.live service (some mark), some id⟩ (.of .clearQuarantine) = .ok ⟨.live service none, some id⟩ := by
  simp [stepHeld, step, liveStep, Outcome.lift]

/-- A move is retired only under a quarantine or over its own fence, and nothing else changes with it. -/
theorem a_move_is_retired_only_under_a_quarantine_or_its_own_fence {held next : Held} {id : Nat} {fenced : Option Nat}
    (accepted : stepHeld held (.retireMove id fenced) = .ok next) :
    (∃ service mark, held.standing = .live service mark ∧ retires mark.isSome id fenced = true) ∧
      next = ⟨held.standing, some id⟩ := by
  obtain ⟨standing, retired⟩ := held
  cases standing with
  | ended decision => simp [stepHeld] at accepted
  | live service mark =>
    by_cases allowed : retires mark.isSome id fenced = true
    · simp only [stepHeld, allowed, ite_true, Except.ok.injEq] at accepted
      exact ⟨⟨service, mark, rfl, allowed⟩, accepted.symm⟩
    · simp [stepHeld, allowed] at accepted

/-- The fence of another move is no reason to retire this one. -/
theorem another_moves_fence_retires_nothing (service : Service) (mark : Option Quarantine) (retired : Option Nat)
    {id other : Nat} (differ : other ≠ id) :
    stepHeld ⟨.live service mark, retired⟩ (.retireMove id (some other)) = .error (.live .invalidState) := by
  simp [stepHeld, retires, differ]

inductive WriterSeat where
  | serving
  | wake
  | ended
  deriving DecidableEq

/-- Only the seat observed after hygiene can serve the act. -/
def writerSeat (held ended : Bool) : WriterSeat :=
  match held, ended with
  | true, _ => .serving
  | false, true => .ended
  | false, false => .wake

def releaseAfterPark (unservedOnFailure : Option Bool) : Prop :=
  unservedOnFailure = some true

theorem a_transient_wake_requires_a_live_unseated_database (held ended : Bool) :
    writerSeat held ended = .wake ↔ held = false ∧ ended = false := by
  cases held <;> cases ended <;> simp [writerSeat]

theorem successful_parking_and_served_seats_are_never_released :
    ¬ releaseAfterPark none ∧ ¬ releaseAfterPark (some false) := by
  simp [releaseAfterPark]

#print axioms a_transient_wake_requires_a_live_unseated_database
#print axioms successful_parking_and_served_seats_are_never_released

/-! ## Controls

Each control is `step` with one guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

def identity : SuspensionId := { database := 1, writerEpoch := 5, retryKey := 9 }
def cut : Cut := { position := 10, version := 7 }
def parked : Service := .suspended identity cut 10 none 0
def mark : Quarantine := { evidence := 3, verifiedThrough := none }

/-- Mutation: an event is admitted after `Standing::Ended` (the ended arm answers as a serving database). -/
def stepAfterEnded : Standing → Event → Outcome Refusal
  | .ended _, event => (liveStep (.serving 0) none event).lift
  | .live service quarantine, event => (liveStep service quarantine event).lift

theorem an_ended_standing_that_admits_an_event_is_not_terminal :
    stepAfterEnded (.ended (.dropped 4)) (.raiseFloor 8) = .ok (.live (.serving 0) none) ∧
      step (.ended (.dropped 4)) (.raiseFloor 8) = .refused (.ended (.dropped 4)) := by
  constructor <;> rfl

/-- Mutation: the terminal seal ignores the quarantine. -/
def finishIgnoringQuarantine (service : Service) (quarantine : Option Quarantine) (decision : Decision) :
    Outcome LiveRefusal :=
  .ok (.ended decision)

theorem a_seal_that_ignores_quarantine_ends_a_quarantined_database :
    finishIgnoringQuarantine parked (some mark) (.sealed 12) = .ok (.ended (.sealed 12)) ∧
      liveStep parked (some mark) (.finish (.sealed 12)) = .refused .quarantined := by
  constructor
  · rfl
  · simp [liveStep, Decision.isSealed]

/-- Mutation: the erase CAS compares the head position only. -/
def eraseOnPosition (service : Service) (quarantine : Option Quarantine) (expected : Expected) (nextCut : Cut) :
    Outcome LiveRefusal :=
  match service with
  | .suspended identity cut verified nonErase retired =>
    if expected.position ≠ cut.position then .refused (.headMismatch cut.position cut.version identity)
    else .ok (.live (.suspended identity nextCut (max verified nextCut.position) nonErase retired) quarantine)
  | _ => .refused .invalidState

theorem an_erase_cas_on_position_only_admits_a_stale_version :
    (eraseOnPosition parked none { position := 10, version := 6 } { position := 11, version := 8 }).accepted = true ∧
      liveStep parked none (.eraseWhileSuspended { position := 10, version := 6 } { position := 11, version := 8 } 8 none)
        = .refused (.headMismatch 10 7 identity) := by
  constructor
  · simp [eraseOnPosition, parked, cut, Outcome.accepted]
  · simp [liveStep, parked, cut, mismatched]

/-- Mutation: a floor raise resets the service to serving, dropping the suspension. -/
def raiseResetting (service : Service) (quarantine : Option Quarantine) (v : Nat) : Outcome LiveRefusal :=
  .ok (.live (.serving 0) quarantine)

theorem a_floor_raise_that_resets_the_service_loses_the_suspension_identity :
    raiseResetting parked none 8 = .ok (.live (.serving 0) none) ∧
      (Service.serving 0).identity ≠ some identity ∧
      liveStep parked none (.raiseFloor 8) = .ok (.live (.suspended identity { cut with version := 8 } 10 none 0) none) := by
  refine ⟨rfl, ?_, rfl⟩
  simp [Service.identity]

/-- Mutation: a restore ends the suspension and retires no epoch. -/
def restoreRetiringNothing : Service → Option Quarantine → Outcome LiveRefusal
  | .suspended _ _ _ _ retired, quarantine => .ok (.live (.serving retired) quarantine)
  | service, quarantine => .ok (.live service quarantine)

/-- Then the epoch that wrote the replaced head still counts as one that may serve, over history that the restore undid. -/
theorem a_restore_that_retires_nothing_leaves_the_replaced_epoch_serving :
    restoreRetiringNothing parked none = .ok (.live (.serving 0) none) ∧
      (Service.serving 0).retiredThrough < 5 ∧
      liveStep parked none (.restore 5) = .ok (.live (.serving 5) none) := by decide

/-- Mutation (before 447bc92248): a mark keeps the selected resume. -/
def markKeepingTheResume (service : Service) (quarantine : Option Quarantine) (mark : Quarantine) : Standing :=
  .live service (some (quarantine.getD mark))

def seated : Service := .resuming identity 6 ⟨cut, 10, 9⟩

theorem a_mark_that_keeps_the_resume_leaves_what_no_reader_opens :
    markKeepingTheResume seated none mark = .live seated (some mark) ∧ ¬ seated.unmarkedResume (some mark) ∧
      liveStep seated none (.recordQuarantine mark) = .ok (.live (.serving 9) (some mark)) := by
  refine ⟨rfl, ?_, rfl⟩
  simp [seated, Service.unmarkedResume]

end Controls

end RTDB.Cell.Standing
