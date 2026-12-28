import Std
import RTDB.Log.Contract
import Logkeeper.Catalog

set_option linter.unusedSimpArgs false

/-!
Pass C3: `LifecycleDesk` typed receipt idempotence under `ReceiptKey` and the single per-pool `expired_through`
watermark.

Production correspondence (`shells/lifecycle-receipts.json`):
- `rust/crates/cell/src/lifecycle/desk.rs`: `LifecycleDesk::admit` (`admitRequest`).
- `rust/crates/cell-registers/src/records.rs`: `check_receipt_admission` (`checks`), `ControlRecords::begin_receipt`
  (`begin`), `ControlRecords::finish_receipt` (`finish`), `ControlRecords::advance_receipt_watermark` (`advance`).

A pool's receipts are a map from receipt keys to records; the watermark is one integer per pool. Admission is
modelled sequentially: one admission reads and writes the pool's records with no other admission in between.
-/

namespace RTDB.Cell.Receipts

inductive Failure where
  | damage
  | otherFormat
  deriving DecidableEq

/-- Only a refusal about returned bytes lets the inventory continue past that key. -/
def decodeFailure (codec unsupported : Bool) : Option Failure :=
  if codec then some .damage else if unsupported then some .otherFormat else none

theorem a_failed_read_stops_the_inventory (codec unsupported : Bool) :
    decodeFailure codec unsupported = none ↔ codec = false ∧ unsupported = false := by
  cases codec <;> cases unsupported <;> simp [decodeFailure]

theorem only_a_format_refusal_reports_another_format (codec unsupported : Bool) :
    decodeFailure codec unsupported = some .otherFormat ↔ codec = false ∧ unsupported = true := by
  cases codec <;> cases unsupported <;> simp [decodeFailure]

/-- A receipt sweep can defer a single bad key even when no bytes were decoded. -/
def rowFailure (codec unsupported badKey : Bool) : Prop :=
  decodeFailure codec unsupported ≠ none ∨ badKey = true

theorem a_store_failure_stops_the_sweep (codec unsupported badKey : Bool) :
    ¬ rowFailure codec unsupported badKey ↔ codec = false ∧ unsupported = false ∧ badKey = false := by
  cases codec <;> cases unsupported <;> cases badKey <;> simp [rowFailure, decodeFailure]

/-- Which observations a node needs, and what it can learn about a bound retry key. -/
def readsPool (proved bound : Bool) : Prop :=
  proved = false ∧ bound = true

def mayTell (proved here : Bool) : Prop :=
  here = true ∨ proved = true

def mayBind (coverage : Option Bool) : Prop :=
  coverage ≠ some false

theorem hiding_a_binding_requires_its_pool (proved here : Bool) (hidden : ¬ mayTell proved here) :
    readsPool proved true ∧ here = false := by
  cases proved <;> cases here <;> simp_all [mayTell, readsPool]

theorem disclosure_does_not_grant_binding (here : Bool) :
    mayTell true here ∧ ¬ mayBind (some false) := by
  simp [mayTell, mayBind]

structure Receipt (Out : Type) where
  fingerprint : Nat
  outcome : Option Out
  deriving DecidableEq

structure Pool (Key Out : Type) where
  receipts : Key → Option (Receipt Out)
  expiredThrough : Int

/-- What `LifecycleDesk::admit` answers. -/
inductive Answer (Out : Type) where
  | expired
  | skewed
  | conflict
  | replayed (outcome : Out)
  | dispatched (outcome : Out)
  deriving DecidableEq

/-- `check_receipt_admission`: `none` admits, otherwise the refusal. -/
def checks {Out : Type} (issuedAt now maxSkew expiredThrough : Int) : Option (Answer Out) :=
  if issuedAt ≤ expiredThrough then some .expired
  else if now + maxSkew < issuedAt then some .skewed
  else none

inductive Probe where
  | tell
  | skip
  | read (issued : Int)
  deriving DecidableEq

/-- Activation has no skew allowance, since even a future receipt can later be replayed. -/
def inspectKey (issued : Option Int) (through : Int) : Probe :=
  match issued with
  | none => .tell
  | some stamp => if stamp ≤ through then .skip else .read stamp

def refuseEvidence (separated : Option Bool) : Prop := separated ≠ some true

def missingPredecessor : Option Nat → Prop
  | none => True
  | some version => version ≤ 1

theorem every_admitted_receipt_was_inspected {Out : Type} (stamp now skew through : Int)
    (admitted : checks (Out := Out) stamp now skew through = none) :
    inspectKey (some stamp) through = .read stamp := by
  by_cases expired : stamp ≤ through
  · simp [checks, expired] at admitted
  · simp [inspectKey, expired]

theorem activation_requires_a_separate_key_and_a_positive_predecessor
    (key : Option Bool) (version : Option Nat) (named : ¬ refuseEvidence key)
    (usable : ¬ missingPredecessor version) :
    key = some true ∧ ∃ prior : Nat, 0 < prior ∧ version = some (prior + 1) := by
  refine ⟨by simpa [refuseEvidence] using named, ?_⟩
  cases version with
  | none => simp [missingPredecessor] at usable
  | some n =>
    change ¬ n ≤ 1 at usable
    exact ⟨n - 1, by omega, congrArg some (by omega)⟩

def update {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (key : Key) (receipt : Receipt Out) :
    Pool Key Out :=
  { pool with receipts := fun other => if other = key then some receipt else pool.receipts other }

/-- `ControlRecords::begin_receipt`: an absent-conditioned create; an existing receipt is left as it is. -/
def begin {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (key : Key) (fingerprint : Nat) :
    Pool Key Out :=
  match pool.receipts key with
  | some _ => pool
  | none => update pool key ⟨fingerprint, none⟩

/-- `ControlRecords::finish_receipt`: records an outcome only on an unfinished receipt of the same request. -/
def finish {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (key : Key) (fingerprint : Nat) (outcome : Out) :
    Pool Key Out :=
  match pool.receipts key with
  | some receipt =>
    if receipt.fingerprint = fingerprint ∧ receipt.outcome = none then update pool key ⟨fingerprint, some outcome⟩
    else pool
  | none => pool

/-- `ControlRecords::advance_receipt_watermark`: a monotone advance. -/
def advance {Key Out : Type} (pool : Pool Key Out) (through : Int) : Pool Key Out :=
  if through ≤ pool.expiredThrough then pool else { pool with expiredThrough := through }

/-- `LifecycleDesk::admit` after its scope, access and history-policy checks, with `dispatchedOutcome` the act's
report should it dispatch. -/
def admitRequest {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (key : Key) (issuedAt now maxSkew : Int)
    (fingerprint : Nat) (dispatchedOutcome : Out) : Answer Out × Pool Key Out :=
  match checks issuedAt now maxSkew pool.expiredThrough with
  | some refusal => (refusal, pool)
  | none =>
    match pool.receipts key with
    | some receipt =>
      if receipt.fingerprint ≠ fingerprint then (.conflict, pool)
      else
        match receipt.outcome with
        | some outcome => (.replayed outcome, pool)
        | none => (.dispatched dispatchedOutcome, finish pool key fingerprint dispatchedOutcome)
    | none =>
      (.dispatched dispatchedOutcome, finish (begin pool key fingerprint) key fingerprint dispatchedOutcome)

/-- The value an answer carries, if it carries one. -/
def Answer.value {Out : Type} : Answer Out → Option Out
  | .replayed outcome => some outcome
  | .dispatched outcome => some outcome
  | _ => none

theorem update_same {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (key : Key) (receipt : Receipt Out) :
    (update pool key receipt).receipts key = some receipt := by
  simp [update]

theorem update_other {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (key other : Key)
    (receipt : Receipt Out) (different : other ≠ key) :
    (update pool key receipt).receipts other = pool.receipts other := by
  simp [update, different]

theorem a_recorded_outcome_is_never_overwritten {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (fingerprint : Nat) (outcome : Out) (recorded : Receipt Out) (finishedBefore : recorded.outcome ≠ none)
    (held : pool.receipts key = some recorded) : (finish pool key fingerprint outcome).receipts key = some recorded := by
  simp [finish, held, finishedBefore]

theorem checks_refuses {Out : Type} {issuedAt now maxSkew expiredThrough : Int} {refusal : Answer Out}
    (refused : checks issuedAt now maxSkew expiredThrough = some refusal) :
    refusal = .expired ∨ refusal = .skewed := by
  unfold checks at refused
  split at refused
  · exact Or.inl (Option.some.inj refused).symm
  · split at refused
    · exact Or.inr (Option.some.inj refused).symm
    · cases refused

theorem a_finished_admission_records_its_outcome {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome outcome : Out)
    (answered : (admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome).1 = .dispatched outcome) :
    (admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome).2.receipts key =
      some ⟨fingerprint, some outcome⟩ := by
  cases admission : checks (Out := Out) issuedAt now maxSkew pool.expiredThrough with
  | some refusal =>
    have refusedAnswer :
        admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome = (refusal, pool) := by
      simp [admitRequest, admission]
    rw [refusedAnswer] at answered
    rcases checks_refuses admission with expired | skewed
    · subst expired
      simp at answered
    · subst skewed
      simp at answered
  | none =>
    cases held : pool.receipts key with
    | none =>
      have created : admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome =
          (.dispatched dispatchedOutcome, finish (begin pool key fingerprint) key fingerprint dispatchedOutcome) := by
        simp [admitRequest, admission, held]
      rw [created] at answered ⊢
      have value : dispatchedOutcome = outcome := by simpa using answered
      subst value
      simp [finish, begin, held, update]
    | some receipt =>
      by_cases same : receipt.fingerprint = fingerprint
      · cases unfinished : receipt.outcome with
        | some recorded =>
          have replay : admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome =
              (.replayed recorded, pool) := by
            simp [admitRequest, admission, held, same, unfinished]
          rw [replay] at answered
          simp at answered
        | none =>
          have resumed : admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome =
              (.dispatched dispatchedOutcome, finish pool key fingerprint dispatchedOutcome) := by
            simp [admitRequest, admission, held, same, unfinished]
          rw [resumed] at answered ⊢
          have value : dispatchedOutcome = outcome := by simpa using answered
          subst value
          simp [finish, held, same, unfinished, update]
      · have conflicting : admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome = (.conflict, pool) := by
          simp [admitRequest, admission, held, same]
        rw [conflicting] at answered
        simp at answered

theorem a_recorded_key_replays_without_dispatching {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome outcome : Out)
    (admitted : checks (Out := Out) issuedAt now maxSkew pool.expiredThrough = none)
    (held : pool.receipts key = some ⟨fingerprint, some outcome⟩) :
    admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome = (.replayed outcome, pool) := by
  simp [admitRequest, admitted, held]

/-- Typed receipt idempotence: once an admission answers with an outcome, every later admission of the same request
under the same key answers that outcome and changes nothing, whatever a fresh dispatch would have reported. -/
theorem a_repeated_request_answers_the_first_outcome {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (issuedAt now later maxSkew : Int) (fingerprint : Nat) (firstOutcome again outcome : Out)
    (answered : (admitRequest pool key issuedAt now maxSkew fingerprint firstOutcome).1 = .dispatched outcome)
    (stillAdmitted : checks (Out := Out) issuedAt later maxSkew
      (admitRequest pool key issuedAt now maxSkew fingerprint firstOutcome).2.expiredThrough = none) :
    admitRequest (admitRequest pool key issuedAt now maxSkew fingerprint firstOutcome).2 key issuedAt later maxSkew fingerprint again =
      (.replayed outcome, (admitRequest pool key issuedAt now maxSkew fingerprint firstOutcome).2) :=
  a_recorded_key_replays_without_dispatching _ key issuedAt later maxSkew fingerprint again outcome stillAdmitted
    (a_finished_admission_records_its_outcome pool key issuedAt now maxSkew fingerprint firstOutcome outcome answered)

theorem a_key_reused_for_another_request_conflicts {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome : Out) (held : Receipt Out)
    (admitted : checks (Out := Out) issuedAt now maxSkew pool.expiredThrough = none)
    (stored : pool.receipts key = some held) (different : held.fingerprint ≠ fingerprint) :
    admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome = (.conflict, pool) := by
  simp [admitRequest, admitted, stored, different]

theorem an_expired_key_is_refused_before_any_write {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome : Out)
    (expired : issuedAt ≤ pool.expiredThrough) :
    admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome = (.expired, pool) := by
  simp [admitRequest, checks, expired]

theorem a_key_beyond_the_skew_is_refused_before_any_write {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome : Out)
    (current : pool.expiredThrough < issuedAt) (ahead : now + maxSkew < issuedAt) :
    admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome = (.skewed, pool) := by
  simp [admitRequest, checks, Int.not_le.mpr current, ahead]

theorem the_watermark_never_regresses {Key Out : Type} (pool : Pool Key Out) (through : Int) :
    pool.expiredThrough ≤ (advance pool through).expiredThrough ∧ through ≤ (advance pool through).expiredThrough ∧
      (advance pool through).receipts = pool.receipts := by
  by_cases behind : through ≤ pool.expiredThrough
  · rw [advance, ite_eq_left behind]
    exact ⟨Int.le_refl _, behind, rfl⟩
  · rw [advance, ite_eq_right behind]
    exact ⟨Int.le_of_lt (Int.not_le.mp behind), Int.le_refl _, rfl⟩

theorem an_expired_key_stays_expired {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out) (through : Int)
    (key : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome : Out)
    (expired : issuedAt ≤ pool.expiredThrough) :
    admitRequest (advance pool through) key issuedAt now maxSkew fingerprint dispatchedOutcome =
      (.expired, advance pool through) :=
  an_expired_key_is_refused_before_any_write _ key issuedAt now maxSkew fingerprint dispatchedOutcome
    (Int.le_trans expired (the_watermark_never_regresses pool through).1)

theorem admission_touches_only_its_own_key {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key other : Key) (issuedAt now maxSkew : Int) (fingerprint : Nat) (dispatchedOutcome : Out)
    (different : other ≠ key) :
    (admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome).2.receipts other = pool.receipts other ∧
      (admitRequest pool key issuedAt now maxSkew fingerprint dispatchedOutcome).2.expiredThrough = pool.expiredThrough := by
  unfold admitRequest
  cases checks (Out := Out) issuedAt now maxSkew pool.expiredThrough with
  | some _ => exact ⟨rfl, rfl⟩
  | none =>
    cases held : pool.receipts key with
    | some receipt =>
      by_cases same : receipt.fingerprint = fingerprint
      · cases unfinished : receipt.outcome with
        | some _ => simp [held, same, unfinished]
        | none => simp [held, same, unfinished, finish, update, different]
      · simp [held, same]
    | none => simp [held, finish, begin, update, different]

open Logkeeper.Catalog.Factors

/-- Only the completed part of a held record. Retain the binding when
projecting the outcome, even on an unchanged finish. -/
def completion {Out : Type} (r : Receipt Out) : Option (Nat × Out) :=
  r.outcome.map (fun o => (r.fingerprint, o))

/-- The cut is relative to the conditional write, not to the return from
finish. The held record is the one at that cut, possibly a rival's. -/
theorem finish_reload {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (fingerprint : Nat) (outcome : Out) (published : Bool)
    (r : Receipt Out) (held : pool.receipts key = some r) :
    ((if published then finish pool key fingerprint outcome else pool).receipts key).bind completion =
      publish (completion r)
        (if r.fingerprint = fingerprint then some (fingerprint, outcome) else none) published := by
  have image :
      ((if published then finish pool key fingerprint outcome else pool).receipts key).bind completion =
        (publish r.outcome (if r.fingerprint = fingerprint then some outcome else none) published).map
          (fun o => (r.fingerprint, o)) := by
    cases published <;> cases ho : r.outcome <;> by_cases same : r.fingerprint = fingerprint <;>
      simp [finish, held, ho, same, update_same, completion, publish]
  rw [image, reload_step]
  by_cases same : r.fingerprint = fingerprint <;> simp [same, completion]

/-- A lost reply after publication cannot authorize another dispatch
while admission remains open, even when the new proposal differs. -/
theorem retry_after_lost_finish {Key Out : Type} [DecidableEq Key] (pool : Pool Key Out)
    (key : Key) (fp : Nat) (first next : Out) (issued now skew : Int)
    (pending : pool.receipts key = some ⟨fp, none⟩)
    (openKey : checks (Out := Out) issued now skew pool.expiredThrough = none) :
    let saved := finish pool key fp first
    admitRequest saved key issued now skew fp next = (.replayed first, saved) := by
  apply a_recorded_key_replays_without_dispatching
  · simpa [finish, pending, update] using openKey
  · simp [finish, pending, update_same]

/-! Negative controls: each guard-ablated step breaks the law named beside it. -/

namespace Controls

private def empty : Pool Nat Nat := ⟨fun _ => none, 10⟩

private def finished : Pool Nat Nat := ⟨fun key => if key = 1 then some ⟨7, some 3⟩ else none, 10⟩

/-- `finish_receipt` without its unfinished-receipt guard (`a_recorded_outcome_is_never_overwritten`). -/
private def finishOverwriting (pool : Pool Nat Nat) (key fingerprint outcome : Nat) : Pool Nat Nat :=
  update pool key ⟨fingerprint, some outcome⟩

theorem equal_outcome_does_not_confirm_a_rival :
    ((finish finished 1 8 3).receipts 1).bind completion = some (7, 3) ∧
      (admitRequest (finish finished 1 8 3) 1 20 20 5 8 3).1 = .conflict := by decide

theorem a_finish_without_its_guard_overwrites_the_recorded_outcome :
    (finishOverwriting finished 1 7 4).receipts 1 = some ⟨7, some 4⟩ ∧
      (finish finished 1 7 4).receipts 1 = some ⟨7, some 3⟩ := by decide

/-- `admit` without its fingerprint comparison (`a_key_reused_for_another_request_conflicts`). -/
private def admitWithoutFingerprint (pool : Pool Nat Nat) (key : Nat) (issuedAt now maxSkew : Int)
    (_fingerprint dispatchedOutcome : Nat) : Answer Nat :=
  match checks issuedAt now maxSkew pool.expiredThrough with
  | some refusal => refusal
  | none =>
    match pool.receipts key with
    | some receipt =>
      match receipt.outcome with
      | some outcome => .replayed outcome
      | none => .dispatched dispatchedOutcome
    | none => .dispatched dispatchedOutcome

theorem a_reused_key_without_its_fingerprint_check_replays_another_request :
    admitWithoutFingerprint finished 1 20 20 5 8 4 = .replayed 3 ∧
      (admitRequest finished 1 20 20 5 8 4).1 = .conflict := by decide

/-- `admit` that dispatches again over a recorded outcome (`a_repeated_request_answers_the_first_outcome`). -/
private def admitRedispatching (pool : Pool Nat Nat) (key : Nat) (issuedAt now maxSkew : Int)
    (fingerprint dispatchedOutcome : Nat) : Answer Nat :=
  match checks issuedAt now maxSkew pool.expiredThrough with
  | some refusal => refusal
  | none =>
    match pool.receipts key with
    | some receipt => if receipt.fingerprint ≠ fingerprint then .conflict else .dispatched dispatchedOutcome
    | none => .dispatched dispatchedOutcome

theorem a_retry_that_dispatches_again_answers_a_new_outcome :
    (admitRequest empty 1 20 20 5 7 3).1 = .dispatched 3 ∧
      admitRedispatching (admitRequest empty 1 20 20 5 7 3).2 1 20 21 5 7 4 = .dispatched 4 ∧
      (admitRequest (admitRequest empty 1 20 20 5 7 3).2 1 20 21 5 7 4).1 = .replayed 3 := by decide

/-- The watermark comparison made strict (`an_expired_key_is_refused_before_any_write`). -/
private def checksStrict (issuedAt now maxSkew expiredThrough : Int) : Option (Answer Nat) :=
  if issuedAt < expiredThrough then some .expired
  else if now + maxSkew < issuedAt then some .skewed
  else none

theorem a_strict_watermark_admits_a_key_at_the_watermark :
    checksStrict 10 20 5 10 = none ∧ checks (Out := Nat) 10 20 5 10 = some .expired := by decide

/-- A watermark set rather than advanced (`the_watermark_never_regresses`). -/
private def setWatermark (pool : Pool Nat Nat) (through : Int) : Pool Nat Nat := { pool with expiredThrough := through }

theorem a_set_watermark_regresses :
    (setWatermark empty 4).expiredThrough = 4 ∧ (advance empty 4).expiredThrough = 10 := by decide

end Controls

end RTDB.Cell.Receipts
