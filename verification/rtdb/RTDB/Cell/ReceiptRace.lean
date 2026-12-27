import Std
import RTDB.Algebra.Join

set_option autoImplicit false
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

/-!
Pass C3-concurrent: `LifecycleDesk` receipts under concurrent retries and a moving `expired_through` watermark.

`RTDB.Cell.Receipts` models one admission at a time. This module interleaves any number of admissions of one
receipt key with each other and with advances of the pool's watermark, one store operation per step.

Production correspondence (`shells/lifecycle-receipts.json`):
- `rust/crates/cell/src/lifecycle/desk.rs`: `LifecycleDesk::admit` is the caller program below. Its steps are the
  first watermark read with `check_receipt_admission` (`Step.start`), `ControlRecords::begin_receipt`
  (`Step.beginFresh`, `Step.beginHeld`), the confirming watermark read and `admit_receipt_step` (`Step.confirm`,
  `admitStep`), the `delete_unfinished_receipt` of a receipt the refused admission created (`Step.cleanup`), the
  dispatch (`Step.dispatch`), `ControlRecords::finish_receipt` (`Step.finishApplied`, `Step.finishLost`), the
  readback with `finish_receipt_step` (`Step.readback`, `finishStep`) and the last watermark re-check
  (`Step.recheck`).
- `rust/crates/cell-registers/src/records.rs`: `ControlRecords::advance_receipt_watermark` (`Step.advance`).

Each store operation is one atomic step. `begin_receipt` is a create and, on conflict, a read; it is modelled at the
read. `finish_receipt`'s `Contended` and `Unchanged` both continue to a readback, modelled as its own step, so the
readback may observe any later state. `delete_unfinished_receipt` reads the receipt and then deletes it; the model
makes the read and the delete one conditional step. The `Controls` section shows what the split allows: with the
condition dropped at the moment of deletion, a finished receipt is removed after a caller answered from it.

Nothing else deletes a receipt in the code, and the model has no other deletion.

`Guards` names each guard the code holds; `Guards.code` holds them all. The laws are stated for `Guards.code`, and
each control drops one guard and exhibits a reachable state that breaks the law named beside it.
-/

namespace RTDB.Cell.ReceiptRace

variable {Out : Type}

/-- A receipt carries the completion bit and the result of comparing the fingerprint.
A disposition, when present, may have no binding.
A binding carries owner and name agreement. -/
def attachRecovery (receipt : Option (Bool × Bool)) (claim : Option (Option (Bool × Bool))) : Bool × Bool :=
  match receipt, claim with
  | none, some (some (true, true)) => (false, true)
  | some (false, false), none => (true, false)
  | some (false, false), some (some (true, true)) => (true, true)
  | _, _ => (false, false)

def attachAbandoned {E : Type} (discardSelected : Bool) (disposition : Except E (Option Bool)) : Prop :=
  discardSelected = true ∧ disposition = .ok (some true)

theorem deletion_needs_an_unfinished_foreign_receipt (receipt : Option (Bool × Bool))
    (claim : Option (Option (Bool × Bool))) :
    (attachRecovery receipt claim).1 = true ↔
      receipt = some (false, false) ∧ (claim = none ∨ claim = some (some (true, true))) := by
  rcases receipt with _ | ⟨(_ | _), (_ | _)⟩ <;>
    rcases claim with _ | (_ | ⟨(_ | _), (_ | _)⟩) <;> simp [attachRecovery]

theorem an_attach_continues_only_under_its_own_claim (receipt : Option (Bool × Bool))
    (claim : Option (Option (Bool × Bool))) :
    (attachRecovery receipt claim).2 = true ↔
      (receipt = none ∨ receipt = some (false, false)) ∧ claim = some (some (true, true)) := by
  rcases receipt with _ | ⟨(_ | _), (_ | _)⟩ <;>
    rcases claim with _ | (_ | ⟨(_ | _), (_ | _)⟩) <;> simp [attachRecovery]

theorem unreadable_disposition_leaves_the_attach_open {E : Type} (selected : Bool) (error : E) :
    ¬ attachAbandoned selected (.error error) ∧ ¬ attachAbandoned (E := E) selected (.ok none) := by
  simp [attachAbandoned]

#print axioms deletion_needs_an_unfinished_foreign_receipt
#print axioms an_attach_continues_only_under_its_own_claim
#print axioms unreadable_disposition_leaves_the_attach_open

inductive ReplayEvidence where
  | conflict
  | preparation
  | reservation
  deriving DecidableEq

def forkReplay (born : Bool) (same : Option Bool) : ReplayEvidence :=
  match same with
  | some false => .conflict
  | _ => if born then .preparation else .reservation

/-- A discard can precede preparation.
After preparation it must match both the original reservation and the presence of a filter. -/
def discardConflict (feed source : Bool) (preparation : Option (Bool × Bool)) : Prop :=
  feed = false ∨ source = false ∨
    match preparation with
    | none => False
    | some (order, filter) => order = false ∨ filter = false

def missingFilterTime (filtered timed : Bool) : Prop :=
  filtered = true ∧ timed = false

theorem prepared_discard_keeps_the_order_and_filter (feed source order filter : Bool) :
    ¬ discardConflict feed source (some (order, filter)) ↔
      feed = true ∧ source = true ∧ order = true ∧ filter = true := by
  cases feed <;> cases source <;> cases order <;> cases filter <;> simp [discardConflict]

theorem unborn_discard_keeps_the_birth_identity (feed source : Bool) :
    ¬ discardConflict feed source none ↔ feed = true ∧ source = true := by
  cases feed <;> cases source <;> simp [discardConflict]

def preparationMatches (preparation : Option Bool) : Prop :=
  preparation = some true

theorem a_live_birth_requires_its_preparation (same preparation : Option Bool) :
    (forkReplay true same = .preparation ∧ preparationMatches preparation) ↔
      same ≠ some false ∧ preparation = some true := by
  rcases same with _ | (_ | _) <;> simp [forkReplay, preparationMatches]

theorem only_a_missing_birth_uses_the_reservation (born : Bool) (same : Option Bool) :
    forkReplay born same = .reservation ↔ born = false ∧ same ≠ some false := by
  cases born <;> rcases same with _ | (_ | _) <;> simp [forkReplay]

#print axioms a_live_birth_requires_its_preparation
#print axioms only_a_missing_birth_uses_the_reservation

structure Receipt (Out : Type) where
  fingerprint : Nat
  outcome : Option Out
  deriving DecidableEq

/-- What an admission answers. `ok` is `LifecycleDesk::admit` returning an outcome, whether recorded by its own
finish, replayed from the receipt it began on, or read back from the race winner. -/
inductive Answer (Out : Type) where
  | expired
  | skewed
  | conflict
  | unavailable
  | ok (outcome : Out)
  deriving DecidableEq

/-- `check_receipt_admission`: `none` passes, otherwise the refusal. -/
def checks (issuedAt now maxSkew watermark : Int) : Option (Answer Out) :=
  if issuedAt ≤ watermark then some .expired
  else if now + maxSkew < issuedAt then some .skewed
  else none

/-- `ReceiptAdmissionStep`. -/
inductive AdmitStep (Out : Type) where
  | expired
  | skewed
  | conflict
  | replay (outcome : Out)
  | dispatch
  deriving DecidableEq

/-- The receipt half of `admit_receipt_step`. -/
def receiptStep (fingerprint : Nat) : Option (Receipt Out) → AdmitStep Out
  | none => .dispatch
  | some held =>
    if held.fingerprint = fingerprint then
      match held.outcome with
      | some outcome => .replay outcome
      | none => .dispatch
    else .conflict

/-- `admit_receipt_step`. -/
def admitStep (issuedAt now maxSkew watermark : Int) (fingerprint : Nat) (existing : Option (Receipt Out)) :
    AdmitStep Out :=
  if issuedAt ≤ watermark then .expired
  else if now + maxSkew < issuedAt then .skewed
  else receiptStep fingerprint existing

/-- `FinishReceiptStep`. -/
inductive FinishStep (Out : Type) where
  | recorded (outcome : Out)
  | replayWinner (outcome : Out)
  | conflict
  | unavailable
  deriving DecidableEq

/-- `finish_receipt_step`. -/
def finishStep (fingerprint : Nat) (dispatched : Out) (applied : Bool) (recorded : Option (Receipt Out)) :
    FinishStep Out :=
  if applied then .recorded dispatched
  else
    match recorded with
    | none => .unavailable
    | some held =>
      if held.fingerprint = fingerprint then
        match held.outcome with
        | some winner => .replayWinner winner
        | none => .unavailable
      else .conflict

/-- Where one admission is. `beganUnder` is the watermark when its receipt was begun and `confirmedUnder` the one
its confirming read returned; both are carried for the expiry laws and change nothing. -/
inductive Phase (Out : Type) where
  | idle
  | ready (firstRead : Int)
  | began (fresh : Bool) (existing : Option (Receipt Out)) (firstRead beganUnder : Int)
  | cleaning (refusal : Answer Out)
  | dispatching (beganUnder confirmedUnder : Int)
  | dispatched (outcome : Out) (beganUnder confirmedUnder : Int)
  | lost (outcome : Out) (beganUnder confirmedUnder : Int)
  | rechecking
  | done (answer : Answer Out)
  deriving DecidableEq

/-- One receipt key of one pool: its receipt, the pool's watermark, and every caller's admission. -/
structure World (Out : Type) where
  receipt : Option (Receipt Out)
  watermark : Int
  phase : Nat → Phase Out

structure Caller where
  fingerprint : Nat
  now : Int

/-- The key's `issued_at_millis`, the desk's skew bound, and each caller's request fingerprint and clock. -/
structure Race where
  issuedAt : Int
  maxSkew : Int
  caller : Nat → Caller

structure Guards where
  /-- `LifecycleDesk::admit` re-reads the watermark after `begin_receipt`. -/
  confirm : Bool
  /-- `finish_receipt` records only on an unfinished receipt of the same request. -/
  finishGuard : Bool
  /-- A caller whose finish lost answers from the recorded receipt (`finish_receipt_step`). -/
  readback : Bool
  /-- `delete_unfinished_receipt` deletes only an unfinished receipt of the same request. -/
  cleanupGuard : Bool

def Guards.code : Guards := ⟨true, true, true, true⟩

def World.set (w : World Out) (c : Nat) (p : Phase Out) : World Out :=
  { w with phase := fun d => if d = c then p else w.phase d }

theorem World.set_same (w : World Out) (c : Nat) (p : Phase Out) : (w.set c p).phase c = p := by
  simp [World.set]

theorem World.set_other (w : World Out) {c d : Nat} (p : Phase Out) (different : d ≠ c) :
    (w.set c p).phase d = w.phase d := by
  simp [World.set, different]

def initial (receipt : Option (Receipt Out)) (watermark : Int) : World Out :=
  ⟨receipt, watermark, fun _ => .idle⟩

/-- The receipt is unfinished and records this request. -/
def unfinishedOf (fingerprint : Nat) : Option (Receipt Out) → Bool
  | none => false
  | some held =>
    match held.outcome with
    | none => decide (held.fingerprint = fingerprint)
    | some _ => false

def finishApplies (g : Guards) (fingerprint : Nat) (receipt : Option (Receipt Out)) : Bool :=
  if g.finishGuard then unfinishedOf fingerprint receipt else receipt.isSome

def cleanupReceipt (g : Guards) (fingerprint : Nat) (receipt : Option (Receipt Out)) : Option (Receipt Out) :=
  if g.cleanupGuard then (if unfinishedOf fingerprint receipt then none else receipt) else none

/-- The wire key and its reservation must expire at the same watermarks. -/
def sameExpiry (decoded recorded : Int) : Prop :=
  ∀ watermark : Int, decoded ≤ watermark ↔ recorded ≤ watermark

theorem sameExpiry_iff (decoded recorded : Int) : sameExpiry decoded recorded ↔ decoded = recorded := by
  constructor
  · intro same
    exact Int.le_antisymm ((same recorded).mpr (Int.le_refl recorded)) ((same decoded).mp (Int.le_refl decoded))
  · rintro rfl
    exact fun _ => Iff.rfl

theorem same_expiry_preserves_admission {decoded recorded : Int} (same : sameExpiry decoded recorded)
    (now skew watermark : Int) :
    checks (Out := Out) decoded now skew watermark = checks recorded now skew watermark := by
  rw [(sameExpiry_iff _ _).mp same]

/-- In a finished receipt only a fork outcome carries a child.
The outer option distinguishes unfinished receipts from finished orders of other kinds. -/
def grantsFork (held : Receipt (Option Nat)) (child : Nat) : Prop :=
  held.outcome = some (some child)

theorem granted_child_survives_cleanup {held : Receipt (Option Nat)} {child : Nat}
    (granted : grantsFork held child) (fingerprint : Nat) :
    cleanupReceipt Guards.code fingerprint (some held) = some held := by
  unfold grantsFork at granted
  simp [cleanupReceipt, Guards.code, unfinishedOf, granted]

theorem a_receipt_grants_only_one_child {held : Receipt (Option Nat)} {a b : Nat}
    (first : grantsFork held a) (second : grantsFork held b) : a = b := by
  unfold grantsFork at first second
  exact Option.some.inj (Option.some.inj (first.symm.trans second))

/-- A cleanup changes exactly those receipts on which the same request can still finish. -/
theorem cleanup_changes_iff_finish_applies (fingerprint : Nat) (receipt : Option (Receipt Out)) :
    cleanupReceipt Guards.code fingerprint receipt ≠ receipt ↔
      finishApplies Guards.code fingerprint receipt = true := by
  cases receipt with
  | none => simp [cleanupReceipt, finishApplies, Guards.code, unfinishedOf]
  | some held =>
    cases h : unfinishedOf fingerprint (some held) <;>
      simp [cleanupReceipt, finishApplies, Guards.code, h]

def confirmRead (g : Guards) (current firstRead : Int) : Int :=
  if g.confirm then current else firstRead

def startPhase (r : Race) (c : Nat) (watermark : Int) : Phase Out :=
  match checks (Out := Out) r.issuedAt (r.caller c).now r.maxSkew watermark with
  | some refusal => .done refusal
  | none => .ready watermark

def confirmPhase (r : Race) (c : Nat) (fresh : Bool) (beganUnder read : Int) (existing : Option (Receipt Out)) :
    Phase Out :=
  match admitStep r.issuedAt (r.caller c).now r.maxSkew read (r.caller c).fingerprint existing with
  | .expired => if fresh then .cleaning .expired else .done .expired
  | .skewed => if fresh then .cleaning .skewed else .done .skewed
  | .conflict => .done .conflict
  | .replay outcome => .done (.ok outcome)
  | .dispatch => .dispatching beganUnder read

def readbackCode (fingerprint : Nat) (dispatched : Out) (receipt : Option (Receipt Out)) : Phase Out :=
  match finishStep fingerprint dispatched false receipt with
  | .recorded outcome => .done (.ok outcome)
  | .replayWinner outcome => .done (.ok outcome)
  | .conflict => .done .conflict
  | .unavailable => .rechecking

def readbackPhase (g : Guards) (fingerprint : Nat) (dispatched : Out) (receipt : Option (Receipt Out)) :
    Phase Out :=
  if g.readback then readbackCode fingerprint dispatched receipt else .done (.ok dispatched)

def recheckAnswer (r : Race) (c : Nat) (watermark : Int) : Answer Out :=
  match checks (Out := Out) r.issuedAt (r.caller c).now r.maxSkew watermark with
  | some refusal => refusal
  | none => .unavailable

theorem confirmRead_code (current firstRead : Int) : confirmRead Guards.code current firstRead = current := rfl

theorem readbackPhase_code (fingerprint : Nat) (dispatched : Out) (receipt : Option (Receipt Out)) :
    readbackPhase Guards.code fingerprint dispatched receipt = readbackCode fingerprint dispatched receipt := rfl

/-- One atomic store operation of one caller, or an advance of the watermark. -/
inductive Step (g : Guards) (r : Race) : World Out → World Out → Prop where
  | start {w : World Out} (c : Nat) (idle : w.phase c = .idle) :
      Step g r w (w.set c (startPhase r c w.watermark))
  | beginFresh {w : World Out} (c : Nat) (firstRead : Int) (ready : w.phase c = .ready firstRead)
      (absent : w.receipt = none) :
      Step g r w (World.set { w with receipt := some ⟨(r.caller c).fingerprint, none⟩ } c
        (.began true none firstRead w.watermark))
  | beginHeld {w : World Out} (c : Nat) (firstRead : Int) (found : Receipt Out)
      (ready : w.phase c = .ready firstRead) (present : w.receipt = some found) :
      Step g r w (w.set c (.began false (some found) firstRead w.watermark))
  | confirm {w : World Out} (c : Nat) (fresh : Bool) (existing : Option (Receipt Out)) (firstRead beganUnder : Int)
      (began : w.phase c = .began fresh existing firstRead beganUnder) :
      Step g r w (w.set c (confirmPhase r c fresh beganUnder (confirmRead g w.watermark firstRead) existing))
  | cleanup {w : World Out} (c : Nat) (refusal : Answer Out) (cleaning : w.phase c = .cleaning refusal) :
      Step g r w (World.set { w with receipt := cleanupReceipt g (r.caller c).fingerprint w.receipt } c
        (.done refusal))
  | dispatch {w : World Out} (c : Nat) (outcome : Out) (beganUnder confirmedUnder : Int)
      (dispatching : w.phase c = .dispatching beganUnder confirmedUnder) :
      Step g r w (w.set c (.dispatched outcome beganUnder confirmedUnder))
  | finishApplied {w : World Out} (c : Nat) (outcome : Out) (beganUnder confirmedUnder : Int)
      (dispatched : w.phase c = .dispatched outcome beganUnder confirmedUnder)
      (applies : finishApplies g (r.caller c).fingerprint w.receipt = true) :
      Step g r w (World.set { w with receipt := some ⟨(r.caller c).fingerprint, some outcome⟩ } c
        (.done (.ok outcome)))
  | finishLost {w : World Out} (c : Nat) (outcome : Out) (beganUnder confirmedUnder : Int)
      (dispatched : w.phase c = .dispatched outcome beganUnder confirmedUnder)
      (refused : finishApplies g (r.caller c).fingerprint w.receipt = false) :
      Step g r w (w.set c (.lost outcome beganUnder confirmedUnder))
  | readback {w : World Out} (c : Nat) (outcome : Out) (beganUnder confirmedUnder : Int)
      (lost : w.phase c = .lost outcome beganUnder confirmedUnder) :
      Step g r w (w.set c (readbackPhase g (r.caller c).fingerprint outcome w.receipt))
  | recheck {w : World Out} (c : Nat) (rechecking : w.phase c = .rechecking) :
      Step g r w (w.set c (.done (recheckAnswer r c w.watermark)))
  | advance {w : World Out} (through : Int) :
      Step g r w { w with watermark := if through ≤ w.watermark then w.watermark else through }

inductive Reach (g : Guards) (r : Race) (w0 : World Out) : World Out → Prop where
  | refl : Reach g r w0 w0
  | step {w w' : World Out} : Reach g r w0 w → Step g r w w' → Reach g r w0 w'

/-! Facts about the pure steps. -/

theorem checks_refuses {issuedAt now maxSkew watermark : Int} {refusal : Answer Out}
    (refused : checks issuedAt now maxSkew watermark = some refusal) :
    refusal = .expired ∨ refusal = .skewed := by
  unfold checks at refused
  by_cases expired : issuedAt ≤ watermark
  · rw [ite_eq_left expired] at refused
    exact Or.inl (Option.some.inj refused).symm
  · rw [ite_eq_right expired] at refused
    by_cases ahead : now + maxSkew < issuedAt
    · rw [ite_eq_left ahead] at refused
      exact Or.inr (Option.some.inj refused).symm
    · rw [ite_eq_right ahead] at refused
      cases refused

theorem admitStep_dispatch {issuedAt now maxSkew watermark : Int} {fingerprint : Nat}
    {existing : Option (Receipt Out)}
    (dispatches : admitStep issuedAt now maxSkew watermark fingerprint existing = .dispatch) :
    watermark < issuedAt := by
  unfold admitStep at dispatches
  by_cases expired : issuedAt ≤ watermark
  · rw [ite_eq_left expired] at dispatches
    cases dispatches
  · exact Int.not_le.mp expired

theorem admitStep_replay {issuedAt now maxSkew watermark : Int} {fingerprint : Nat}
    {existing : Option (Receipt Out)} {outcome : Out}
    (replays : admitStep issuedAt now maxSkew watermark fingerprint existing = .replay outcome) :
    existing = some ⟨fingerprint, some outcome⟩ := by
  unfold admitStep at replays
  by_cases expired : issuedAt ≤ watermark
  · rw [ite_eq_left expired] at replays
    cases replays
  · rw [ite_eq_right expired] at replays
    by_cases ahead : now + maxSkew < issuedAt
    · rw [ite_eq_left ahead] at replays
      cases replays
    · rw [ite_eq_right ahead] at replays
      cases existing with
      | none => simp [receiptStep] at replays
      | some held =>
        cases held with
        | mk f recorded =>
          by_cases same : f = fingerprint
          · subst same
            cases recorded with
            | none => simp [receiptStep] at replays
            | some v =>
              simp [receiptStep] at replays
              subst replays
              rfl
          · simp [receiptStep, same] at replays

theorem applies_unfinished {fingerprint : Nat} {receipt : Option (Receipt Out)}
    (applies : finishApplies Guards.code fingerprint receipt = true) : ∃ f, receipt = some ⟨f, none⟩ := by
  cases receipt with
  | none => simp [finishApplies, unfinishedOf, Guards.code] at applies
  | some held =>
    cases held with
    | mk f recorded =>
      cases recorded with
      | none => exact ⟨f, rfl⟩
      | some v => simp [finishApplies, unfinishedOf, Guards.code] at applies

theorem cleanup_keeps_finished {fingerprint : Nat} {receipt : Option (Receipt Out)} {held : Receipt Out}
    (present : receipt = some held) (finished : held.outcome ≠ none) :
    cleanupReceipt Guards.code fingerprint receipt = some held := by
  subst present
  cases held with
  | mk f recorded =>
    cases recorded with
    | none => exact (finished rfl).elim
    | some v => rfl

/-! The invariant, one clause per phase of one caller. -/

def PhaseOk (r : Race) (w : World Out) (c : Nat) : Phase Out → Prop
  | .done (.ok outcome) => w.receipt = some ⟨(r.caller c).fingerprint, some outcome⟩
  | .began _ existing _ beganUnder =>
    (∀ held : Receipt Out, existing = some held → held.outcome ≠ none → w.receipt = some held) ∧
      beganUnder ≤ w.watermark
  | .cleaning refusal => refusal = .expired ∨ refusal = .skewed
  | .dispatching beganUnder _ => beganUnder < r.issuedAt
  | .dispatched _ beganUnder _ => beganUnder < r.issuedAt
  | .lost _ beganUnder _ => beganUnder < r.issuedAt
  | _ => True

def Inv (r : Race) (w : World Out) : Prop := ∀ c, PhaseOk r w c (w.phase c)

theorem PhaseOk.transfer {r : Race} {w w' : World Out} {c : Nat} {p : Phase Out}
    (kept : ∀ held : Receipt Out, w.receipt = some held → held.outcome ≠ none → w'.receipt = some held)
    (rises : w.watermark ≤ w'.watermark) (ok : PhaseOk r w c p) : PhaseOk r w' c p := by
  cases p with
  | idle => exact True.intro
  | ready _ => exact True.intro
  | began fresh existing firstRead beganUnder =>
    have old : (∀ held : Receipt Out, existing = some held → held.outcome ≠ none → w.receipt = some held) ∧
        beganUnder ≤ w.watermark := ok
    exact And.intro (fun held found finished => kept held (old.1 held found finished) finished)
      (Int.le_trans old.2 rises)
  | cleaning refusal => exact ok
  | dispatching _ _ => exact ok
  | dispatched _ _ _ => exact ok
  | lost _ _ _ => exact ok
  | rechecking => exact True.intro
  | done answer =>
    cases answer with
    | ok outcome =>
      have old : w.receipt = some ⟨(r.caller c).fingerprint, some outcome⟩ := ok
      exact kept _ old (Option.some_ne_none outcome)
    | expired => exact True.intro
    | skewed => exact True.intro
    | conflict => exact True.intro
    | unavailable => exact True.intro

theorem inv_set {r : Race} {w base : World Out} {c : Nat} {p : Phase Out} (inv : Inv r w)
    (kept : ∀ held : Receipt Out, w.receipt = some held → held.outcome ≠ none → (base.set c p).receipt = some held)
    (rises : w.watermark ≤ (base.set c p).watermark)
    (phases : ∀ d, base.phase d = w.phase d)
    (stepped : PhaseOk r (base.set c p) c p) : Inv r (base.set c p) := by
  intro d
  by_cases same : d = c
  · rw [same, World.set_same]
    exact stepped
  · have old : PhaseOk r w d (base.phase d) := by
      rw [phases d]
      exact inv d
    rw [World.set_other base p same]
    exact PhaseOk.transfer kept rises old

theorem initial_inv (r : Race) (receipt : Option (Receipt Out)) (watermark : Int) :
    Inv r (initial receipt watermark) := by
  intro _
  exact True.intro

theorem startPhase_ok {r : Race} {v : World Out} {c : Nat} {watermark : Int} :
    PhaseOk r v c (startPhase r c watermark) := by
  unfold startPhase
  cases refused : checks (Out := Out) r.issuedAt (r.caller c).now r.maxSkew watermark with
  | none => exact True.intro
  | some refusal =>
    rcases checks_refuses refused with expired | skewed
    · subst expired
      exact True.intro
    · subst skewed
      exact True.intro

theorem confirmPhase_ok {r : Race} {v : World Out} {c : Nat} {fresh : Bool} {beganUnder read : Int}
    {existing receipt : Option (Receipt Out)}
    (held : ∀ h : Receipt Out, existing = some h → h.outcome ≠ none → receipt = some h)
    (below : beganUnder ≤ read) (current : v.receipt = receipt) :
    PhaseOk r v c (confirmPhase r c fresh beganUnder read existing) := by
  unfold confirmPhase
  cases decided : admitStep r.issuedAt (r.caller c).now r.maxSkew read (r.caller c).fingerprint existing with
  | expired =>
    cases fresh
    · exact True.intro
    · exact Or.inl rfl
  | skewed =>
    cases fresh
    · exact True.intro
    · exact Or.inr rfl
  | conflict => exact True.intro
  | replay outcome =>
    have found := admitStep_replay decided
    exact current.trans (held _ found (Option.some_ne_none outcome))
  | dispatch => exact Int.lt_of_le_of_lt below (admitStep_dispatch decided)

theorem readbackCode_ok {r : Race} {v : World Out} {c : Nat} {dispatched : Out} {receipt : Option (Receipt Out)}
    (current : v.receipt = receipt) : PhaseOk r v c (readbackCode (r.caller c).fingerprint dispatched receipt) := by
  cases receipt with
  | none => exact True.intro
  | some held =>
    cases held with
    | mk f recorded =>
      by_cases same : f = (r.caller c).fingerprint
      · cases recorded with
        | none =>
          have answer : readbackCode (r.caller c).fingerprint dispatched (some ⟨f, none⟩) = .rechecking := by
            simp [readbackCode, finishStep, same]
          rw [answer]
          exact True.intro
        | some winner =>
          have answer : readbackCode (r.caller c).fingerprint dispatched (some ⟨f, some winner⟩) =
              .done (.ok winner) := by
            simp [readbackCode, finishStep, same]
          rw [answer]
          show v.receipt = some ⟨(r.caller c).fingerprint, some winner⟩
          rw [current, same]
      · have answer : readbackCode (r.caller c).fingerprint dispatched (some ⟨f, recorded⟩) = .done .conflict := by
          simp [readbackCode, finishStep, same]
        rw [answer]
        exact True.intro

theorem recheck_ok {r : Race} {v : World Out} {c : Nat} {watermark : Int} :
    PhaseOk r v c (.done (recheckAnswer r c watermark)) := by
  unfold recheckAnswer
  cases refused : checks (Out := Out) r.issuedAt (r.caller c).now r.maxSkew watermark with
  | none => exact True.intro
  | some refusal =>
    rcases checks_refuses refused with expired | skewed
    · subst expired
      exact True.intro
    · subst skewed
      exact True.intro

/-! Laws of a single step. -/

/-- A finished receipt is never replaced or removed: no create, finish or cleanup touches it. -/
theorem a_finished_receipt_is_never_replaced_or_removed {r : Race} {w w' : World Out}
    (step : Step Guards.code r w w') (held : Receipt Out) (present : w.receipt = some held)
    (finished : held.outcome ≠ none) : w'.receipt = some held := by
  cases step with
  | start c idle => exact present
  | beginFresh c firstRead ready absent =>
    rw [absent] at present
    cases present
  | beginHeld c firstRead found ready found_present => exact present
  | confirm c fresh existing firstRead beganUnder began => exact present
  | cleanup c refusal cleaning =>
    exact cleanup_keeps_finished (fingerprint := (r.caller c).fingerprint) present finished
  | dispatch c outcome beganUnder confirmedUnder dispatching => exact present
  | finishApplied c outcome beganUnder confirmedUnder dispatched applies =>
    obtain ⟨f, unfinished⟩ := applies_unfinished applies
    rw [unfinished] at present
    cases present
    exact (finished rfl).elim
  | finishLost c outcome beganUnder confirmedUnder dispatched refused => exact present
  | readback c outcome beganUnder confirmedUnder lost => exact present
  | recheck c rechecking => exact present
  | advance through => exact present

theorem the_watermark_never_regresses {g : Guards} {r : Race} {w w' : World Out} (step : Step g r w w') :
    w.watermark ≤ w'.watermark := by
  cases step with
  | start c idle => exact Int.le_refl _
  | beginFresh c firstRead ready absent => exact Int.le_refl _
  | beginHeld c firstRead found ready present => exact Int.le_refl _
  | confirm c fresh existing firstRead beganUnder began => exact Int.le_refl _
  | cleanup c refusal cleaning => exact Int.le_refl _
  | dispatch c outcome beganUnder confirmedUnder dispatching => exact Int.le_refl _
  | finishApplied c outcome beganUnder confirmedUnder dispatched applies => exact Int.le_refl _
  | finishLost c outcome beganUnder confirmedUnder dispatched refused => exact Int.le_refl _
  | readback c outcome beganUnder confirmedUnder lost => exact Int.le_refl _
  | recheck c rechecking => exact Int.le_refl _
  | advance through =>
    show w.watermark ≤ (if through ≤ w.watermark then w.watermark else through)
    split
    · exact Int.le_refl _
    · rename_i ahead
      exact Int.le_of_lt (Int.not_le.mp ahead)

theorem step_preserves {r : Race} {w w' : World Out} (inv : Inv r w) (step : Step Guards.code r w w') :
    Inv r w' := by
  have kept := a_finished_receipt_is_never_replaced_or_removed step
  have rises := the_watermark_never_regresses step
  cases step with
  | start c idle =>
    refine inv_set inv kept rises (fun _ => rfl) ?_
    exact startPhase_ok
  | beginFresh c firstRead ready absent =>
    refine inv_set inv kept rises (fun _ => rfl) ?_
    exact And.intro (fun held found _ => by cases found) (Int.le_refl _)
  | beginHeld c firstRead found ready present =>
    refine inv_set inv kept rises (fun _ => rfl) ?_
    refine And.intro ?_ (Int.le_refl _)
    intro held same _
    cases same
    exact present
  | confirm c fresh existing firstRead beganUnder began =>
    have old : (∀ held : Receipt Out, existing = some held → held.outcome ≠ none → w.receipt = some held) ∧
        beganUnder ≤ w.watermark := by
      have here := inv c
      rw [began] at here
      exact here
    refine inv_set inv kept rises (fun _ => rfl) ?_
    rw [confirmRead_code]
    refine confirmPhase_ok old.1 old.2 ?_
    rfl
  | cleanup c refusal cleaning =>
    have old : refusal = .expired ∨ refusal = .skewed := by
      have here := inv c
      rw [cleaning] at here
      exact here
    refine inv_set inv kept rises (fun _ => rfl) ?_
    rcases old with expired | skewed
    · subst expired
      exact True.intro
    · subst skewed
      exact True.intro
  | dispatch c outcome beganUnder confirmedUnder dispatching =>
    have old : beganUnder < r.issuedAt := by
      have here := inv c
      rw [dispatching] at here
      exact here
    exact inv_set inv kept rises (fun _ => rfl) old
  | finishApplied c outcome beganUnder confirmedUnder dispatched applies =>
    refine inv_set inv kept rises (fun _ => rfl) ?_
    rfl
  | finishLost c outcome beganUnder confirmedUnder dispatched refused =>
    have old : beganUnder < r.issuedAt := by
      have here := inv c
      rw [dispatched] at here
      exact here
    exact inv_set inv kept rises (fun _ => rfl) old
  | readback c outcome beganUnder confirmedUnder lost =>
    refine inv_set inv kept rises (fun _ => rfl) ?_
    rw [readbackPhase_code]
    refine readbackCode_ok ?_
    rfl
  | recheck c rechecking =>
    refine inv_set inv kept rises (fun _ => rfl) ?_
    exact recheck_ok
  | advance through =>
    intro d
    exact PhaseOk.transfer kept rises (inv d)

theorem reach_inv {r : Race} {w0 w : World Out} (inv0 : Inv r w0) (reach : Reach Guards.code r w0 w) :
    Inv r w := by
  induction reach with
  | refl => exact inv0
  | step _ last ih => exact step_preserves ih last

/-! Laws of every reachable state, from any starting receipt and watermark with every caller idle. -/

section Reachable

variable {r : Race} {seed : Option (Receipt Out)} {floor : Int} {w : World Out}

/-- Every outcome an admission answers is the outcome recorded on the receipt, under that admission's own request:
the winner of `finish_receipt` answers what it recorded, a replay answers what it found, and the loser of the race
answers what it reads back. -/
theorem every_answer_is_the_recorded_outcome (reach : Reach Guards.code r (initial seed floor) w) {c : Nat}
    {outcome : Out} (answered : w.phase c = .done (.ok outcome)) :
    w.receipt = some ⟨(r.caller c).fingerprint, some outcome⟩ := by
  have here := reach_inv (initial_inv r seed floor) reach c
  rw [answered] at here
  exact here

/-- Concurrent retries answer one outcome: any two admissions of the key that answer an outcome answer the same
one, and for the same request. -/
theorem concurrent_retries_answer_one_outcome (reach : Reach Guards.code r (initial seed floor) w) {c d : Nat}
    {first second : Out} (answeredFirst : w.phase c = .done (.ok first))
    (answeredSecond : w.phase d = .done (.ok second)) :
    first = second ∧ (r.caller c).fingerprint = (r.caller d).fingerprint := by
  have recordedFirst := every_answer_is_the_recorded_outcome reach answeredFirst
  have recordedSecond := every_answer_is_the_recorded_outcome reach answeredSecond
  rw [recordedFirst] at recordedSecond
  have same := Receipt.mk.inj (Option.some.inj recordedSecond)
  exact ⟨Option.some.inj same.2, same.1⟩

/-- Expiry: an admission dispatches only if the watermark was still below its key when it began its receipt. A
receipt begun once the watermark reached the key, including one recreated after a stale first read, is never
dispatched. -/
theorem a_dispatching_admission_began_below_its_key (reach : Reach Guards.code r (initial seed floor) w)
    {c : Nat} {beganUnder confirmedUnder : Int}
    (dispatching : w.phase c = .dispatching beganUnder confirmedUnder) : beganUnder < r.issuedAt := by
  have here := reach_inv (initial_inv r seed floor) reach c
  rw [dispatching] at here
  exact here

theorem a_dispatched_admission_began_below_its_key (reach : Reach Guards.code r (initial seed floor) w)
    {c : Nat} {outcome : Out} {beganUnder confirmedUnder : Int}
    (dispatched : w.phase c = .dispatched outcome beganUnder confirmedUnder) : beganUnder < r.issuedAt := by
  have here := reach_inv (initial_inv r seed floor) reach c
  rw [dispatched] at here
  exact here

theorem a_finishing_admission_began_below_its_key (reach : Reach Guards.code r (initial seed floor) w)
    {c : Nat} {outcome : Out} {beganUnder confirmedUnder : Int}
    (lost : w.phase c = .lost outcome beganUnder confirmedUnder) : beganUnder < r.issuedAt := by
  have here := reach_inv (initial_inv r seed floor) reach c
  rw [lost] at here
  exact here

end Reachable

/-- Expiry: once the watermark reaches the key, an admission that starts is refused before it writes. -/
theorem an_admission_starting_at_or_past_its_key_is_refused (r : Race) (c : Nat) (watermark : Int)
    (expired : r.issuedAt ≤ watermark) : startPhase (Out := Out) r c watermark = .done .expired := by
  simp [startPhase, checks, expired]

/-- Expiry: a confirming read at or past the key refuses, and a receipt the admission created goes to cleanup. -/
theorem a_confirm_at_or_past_its_key_refuses (r : Race) (c : Nat) (fresh : Bool) (beganUnder read : Int)
    (existing : Option (Receipt Out)) (expired : r.issuedAt ≤ read) :
    confirmPhase r c fresh beganUnder read existing = (if fresh then .cleaning .expired else .done .expired) := by
  simp [confirmPhase, admitStep, expired]

/-- Expiry: a finish that can be neither recorded nor read back answers the expiry once the watermark reached the
key, not an unknown outcome. -/
theorem a_recheck_at_or_past_its_key_refuses (r : Race) (c : Nat) (watermark : Int)
    (expired : r.issuedAt ≤ watermark) : recheckAnswer (Out := Out) r c watermark = .expired := by
  simp [recheckAnswer, checks, expired]

/-- The loser of the `finish_receipt` race answers the winner's outcome. -/
theorem a_lost_finish_answers_the_winner (fingerprint : Nat) (dispatched winner : Out) :
    readbackCode fingerprint dispatched (some ⟨fingerprint, some winner⟩) = .done (.ok winner) := by
  simp [readbackCode, finishStep]

/-- Cleanup removes the admission's own unfinished receipt, and leaves every other receipt as it is. -/
theorem cleanup_removes_its_own_unfinished_receipt (fingerprint : Nat) :
    cleanupReceipt (Out := Out) Guards.code fingerprint (some ⟨fingerprint, none⟩) = none := by
  simp [cleanupReceipt, unfinishedOf, Guards.code]

theorem cleanup_leaves_any_other_receipt (fingerprint : Nat) (receipt : Option (Receipt Out))
    (other : receipt ≠ some ⟨fingerprint, none⟩) : cleanupReceipt Guards.code fingerprint receipt = receipt := by
  cases receipt with
  | none => rfl
  | some held =>
    cases held with
    | mk f recorded =>
      cases recorded with
      | some v => rfl
      | none =>
        have different : f ≠ fingerprint := by
          intro same
          subst same
          exact other rfl
        simp [cleanupReceipt, unfinishedOf, Guards.code, different]

/-! Negative controls: each drops one guard of `Guards.code` and reaches a state that breaks the law named beside
it. Callers 0 and 1 send the same request (fingerprint 7) under key 10, with the watermark at 5. -/

namespace Controls

private def race : Race := ⟨10, 100, fun _ => ⟨7, 0⟩⟩

private def empty : World Nat := initial none 5

/-- No confirming read (`a_dispatching_admission_began_below_its_key`): the watermark passes the key between the
first read and `begin_receipt`, the receipt is created again, and the admission dispatches. -/
def skipReRead : Guards := { Guards.code with confirm := false }

theorem without_the_confirming_read_an_expired_key_dispatches :
    ∃ w, Reach skipReRead race empty w ∧ w.phase 0 = .dispatching 20 5 ∧ ¬ ((20 : Int) < race.issuedAt) :=
  ⟨_,
    Reach.step (Reach.step (Reach.step (Reach.step Reach.refl
      (Step.start 0 (by decide)))
      (Step.advance 20))
      (Step.beginFresh 0 5 (by decide) (by decide)))
      (Step.confirm 0 true none 5 20 (by decide)),
    by decide, by decide⟩

/-- A lost finish answering its own dispatched outcome (`concurrent_retries_answer_one_outcome`). -/
def answerOwnOutcome : Guards := { Guards.code with readback := false }

theorem answering_a_lost_finish_from_its_own_dispatch_splits_the_answers :
    ∃ w, Reach answerOwnOutcome race empty w ∧ w.phase 0 = .done (.ok 1) ∧ w.phase 1 = .done (.ok 2) :=
  ⟨_,
    Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step
      (Reach.step (Reach.step (Reach.step Reach.refl
      (Step.start 0 (by decide)))
      (Step.start 1 (by decide)))
      (Step.beginFresh 0 5 (by decide) (by decide)))
      (Step.beginHeld 1 5 ⟨7, none⟩ (by decide) (by decide)))
      (Step.confirm 0 true none 5 5 (by decide)))
      (Step.confirm 1 false (some ⟨7, none⟩) 5 5 (by decide)))
      (Step.dispatch 0 1 5 5 (by decide)))
      (Step.dispatch 1 2 5 5 (by decide)))
      (Step.finishApplied 0 1 5 5 (by decide) (by decide)))
      (Step.finishLost 1 2 5 5 (by decide) (by decide)))
      (Step.readback 1 2 5 5 (by decide)),
    by decide, by decide⟩

/-- The same schedule under the code's guards: the loser answers the winner's outcome. -/
theorem the_code_answers_a_lost_finish_from_the_winner :
    ∃ w, Reach Guards.code race empty w ∧ w.phase 0 = .done (.ok 1) ∧ w.phase 1 = .done (.ok 1) :=
  ⟨_,
    Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step
      (Reach.step (Reach.step (Reach.step Reach.refl
      (Step.start 0 (by decide)))
      (Step.start 1 (by decide)))
      (Step.beginFresh 0 5 (by decide) (by decide)))
      (Step.beginHeld 1 5 ⟨7, none⟩ (by decide) (by decide)))
      (Step.confirm 0 true none 5 5 (by decide)))
      (Step.confirm 1 false (some ⟨7, none⟩) 5 5 (by decide)))
      (Step.dispatch 0 1 5 5 (by decide)))
      (Step.dispatch 1 2 5 5 (by decide)))
      (Step.finishApplied 0 1 5 5 (by decide) (by decide)))
      (Step.finishLost 1 2 5 5 (by decide) (by decide)))
      (Step.readback 1 2 5 5 (by decide)),
    by decide, by decide⟩

/-- `finish_receipt` over a finished receipt (`concurrent_retries_answer_one_outcome`). -/
def finishUnguarded : Guards := { Guards.code with finishGuard := false }

theorem an_unguarded_finish_overwrites_the_first_answer :
    ∃ w, Reach finishUnguarded race empty w ∧ w.phase 0 = .done (.ok 1) ∧ w.phase 1 = .done (.ok 2) :=
  ⟨_,
    Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step
      (Reach.step (Reach.step Reach.refl
      (Step.start 0 (by decide)))
      (Step.start 1 (by decide)))
      (Step.beginFresh 0 5 (by decide) (by decide)))
      (Step.beginHeld 1 5 ⟨7, none⟩ (by decide) (by decide)))
      (Step.confirm 0 true none 5 5 (by decide)))
      (Step.confirm 1 false (some ⟨7, none⟩) 5 5 (by decide)))
      (Step.dispatch 0 1 5 5 (by decide)))
      (Step.dispatch 1 2 5 5 (by decide)))
      (Step.finishApplied 0 1 5 5 (by decide) (by decide)))
      (Step.finishApplied 1 2 5 5 (by decide) (by decide)),
    by decide, by decide⟩

/-- Cleanup deleting whatever it finds (`every_answer_is_the_recorded_outcome`): caller 1 created the receipt and
its confirming read finds the key expired; caller 0, which confirmed earlier on caller 1's receipt, finishes it;
the cleanup then removes the finished receipt caller 0 answered from. This is the window between the read and the
delete of `delete_unfinished_receipt`. -/
def cleanupUnguarded : Guards := { Guards.code with cleanupGuard := false }

theorem an_unguarded_cleanup_removes_an_answered_receipt :
    ∃ w, Reach cleanupUnguarded race empty w ∧ w.phase 0 = .done (.ok 1) ∧ w.receipt = none :=
  ⟨_,
    Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step (Reach.step
      (Reach.step (Reach.step Reach.refl
      (Step.start 1 (by decide)))
      (Step.beginFresh 1 5 (by decide) (by decide)))
      (Step.start 0 (by decide)))
      (Step.beginHeld 0 5 ⟨7, none⟩ (by decide) (by decide)))
      (Step.confirm 0 false (some ⟨7, none⟩) 5 5 (by decide)))
      (Step.advance 20))
      (Step.confirm 1 true none 5 5 (by decide)))
      (Step.dispatch 0 1 5 5 (by decide)))
      (Step.finishApplied 0 1 5 5 (by decide) (by decide)))
      (Step.cleanup 1 .expired (by decide)),
    by decide, by decide⟩

end Controls

end RTDB.Cell.ReceiptRace

namespace RTDB.Cell.ReceiptRace.Clock

/-- Microseconds behind and ahead, and parts per million. -/
structure Bounds where
  behind : Nat
  ahead : Nat
  rate : Nat
  deriving DecidableEq

def join (a b : Bounds) : Bounds :=
  ⟨max a.behind b.behind, max a.ahead b.ahead, max a.rate b.rate⟩

def covers (a b : Bounds) : Bool :=
  decide (b.behind ≤ a.behind ∧ b.ahead ≤ a.ahead ∧ b.rate ≤ a.rate)

theorem join_is_lawful : RTDB.Algebra.Joins (fun wide narrow => covers wide narrow = true) join where
  refl _ := decide_eq_true ⟨Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  through a b c ab bc := by
    simp only [covers, decide_eq_true_eq] at ab bc ⊢
    omega
  left _ _ := decide_eq_true ⟨Nat.le_max_left _ _, Nat.le_max_left _ _, Nat.le_max_left _ _⟩
  right _ _ := decide_eq_true ⟨Nat.le_max_right _ _, Nat.le_max_right _ _, Nat.le_max_right _ _⟩
  least a b high above_a above_b := by
    simp only [covers, decide_eq_true_eq] at above_a above_b ⊢
    simp only [join]
    omega

theorem joined_covers_both (a b : Bounds) :
    covers (join a b) a = true ∧ covers (join a b) b = true :=
  ⟨join_is_lawful.left a b, join_is_lawful.right a b⟩

/-- One projection of ReceiptSweep/clock and its target register.
The version abstracts the non-reused write identity and its conditional tag.
A crash preserves all fields. A pending publication is irrevocable.
For a pool, required includes its own registered bounds as well as the cell floor. -/
structure Gate where
  version : Nat
  required : Bounds
  pending : Option Int
  durable : Option Int

def project (g : Gate) : Gate :=
  match g.pending with
  | none => g
  | some value => { g with durable := some (max (g.durable.getD value) value) }

def acquire (g : Gate) (requested : Bounds) : Gate :=
  { project g with version := g.version + 1, pending := none, required := join g.required requested }

theorem help_before_widen (g : Gate) (p : Bounds) (n : Int) (h : g.pending = some n) :
    (acquire g p).durable = some (max (g.durable.getD n) n) ∧
    (acquire (project g) p).durable = (acquire g p).durable := by
  simp [acquire, project, h]
  <;> omega

structure Answer where
  policy : Bounds
  effective : Bounds
  loUs : Int

/-- The caller supplies the fresh roster decision after observing the ready version.
Coverage uses the policy on the answer, never its effective fleet bounds. -/
def propose (g : Gate) (seen : Nat) (ranked : Bool) (a : Answer) (value : Int) : Option Gate :=
  if g.version = seen ∧ g.pending = none ∧ ranked = true ∧ covers a.policy g.required = true then
    some { g with version := seen + 1, pending := some value }
  else none

theorem widening_fences_either_proposal (g : Gate) (p : Bounds) (a : Answer) (value : Int) :
    propose (acquire g p) g.version true a value = none := by
  simp [propose, acquire]

theorem unranked_refused (g : Gate) (a : Answer) (value : Int) :
    propose g g.version false a value = none := by simp [propose]

theorem first_contact_survives_departure (g : Gate) (wide narrow : Bounds) :
    covers (acquire (acquire g wide) narrow).required wide = true := by
  simp [acquire, covers, join]
  <;> omega

def reserveMs (p : Bounds) (skew : Int) : Int :=
  max (max skew 0) (Int.ofNat ((max p.behind p.ahead + 999) / 1000))

def cutoff (g : Gate) (a : Answer) (retryMs skew : Int) : Int :=
  a.loUs / 1000 - (retryMs + reserveMs g.required skew)

def ordinary (g : Gate) (seen : Nat) (ranked : Bool) (a : Answer) (retryMs skew : Int) : Option Gate :=
  let n := cutoff g a retryMs skew
  if 0 ≤ n then propose g seen ranked a n else none

/-- The trusted inputs are the X-7 bound for this answer under sufficient policy
and the actual issuance skew. The admitted cutoff constructs the admission race step.
Time is measured in whole milliseconds here, with retry rounded upward by the caller. -/
theorem ordinary_projection {Out : Type} (w : World Out) (r : Race)
    (g approved : Gate) (seen : Nat) (ranked : Bool) (a : Answer)
    (retryMs createdMs endMs : Int)
    (accepted : ordinary g seen ranked a retryMs r.maxSkew = some approved)
    (x7 : covers a.policy g.required = true → a.loUs ≤ endMs * 1000 + 999)
    (issuance : createdMs ≤ r.issuedAt + reserveMs g.required r.maxSkew)
    (eligible : r.issuedAt ≤ cutoff g a retryMs r.maxSkew) :
    ranked = true ∧ createdMs + retryMs ≤ endMs ∧
    ∃ n, approved.pending = some n ∧
      Step Guards.code r w { w with watermark := if n ≤ w.watermark then w.watermark else n } := by
  simp only [ordinary, propose] at accepted
  split at accepted
  · split at accepted
    · rename_i guard
      have lower := x7 guard.2.2.2
      cases accepted
      refine ⟨guard.2.2.1, ?_, _, rfl, Step.advance _⟩
      unfold cutoff at eligible
      omega
    · contradiction
  · contradiction

/-- A perpetual key has no horizon. A finite key lapses at equality. -/
def elapsed (horizon : Option Int) (floor : Int) : Prop :=
  ∃ h, horizon = some h ∧ h ≤ floor

theorem birth_projection (g approved : Gate) (seen : Nat) (ranked : Bool) (a : Answer)
    (endUs : Int) (horizon : Option Int)
    (accepted : propose g seen ranked a a.loUs = some approved)
    (x7 : covers a.policy g.required = true → a.loUs ≤ endUs)
    (eligible : elapsed horizon a.loUs) :
    ranked = true ∧ approved.pending = some a.loUs ∧ elapsed horizon endUs := by
  unfold propose at accepted
  split at accepted
  · rename_i guard
    cases accepted
    obtain ⟨h, key, past⟩ := eligible
    exact ⟨guard.2.2.1, rfl, h, key, Int.le_trans past (x7 guard.2.2.2)⟩
  · contradiction

theorem perpetual_never_elapsed (floor : Int) : ¬elapsed none floor := by simp [elapsed]

/-- Distance counts predecessors of a permanently advancing, covering source in circular order.
After four misses the next window starts four names closer, including after restart.
An advancing covering hit earlier in the window already serves this batch. -/
def windows (distance : Nat) := distance / 4 + 1

theorem bounded_rotation (distance : Nat) :
    (distance < 4 → windows distance = 1) ∧
    (4 ≤ distance → windows (distance - 4) + 1 = windows distance) := by
  unfold windows
  omega

example : windows 4 = 2 := by decide

example : covers ⟨500000, 1500000, 500⟩ ⟨120000000, 120000000, 500⟩ = false := by decide

end RTDB.Cell.ReceiptRace.Clock

namespace RTDB.Cell.ReceiptRace.Clock

/-- The active incarnation and roster revision are non-recurrent under X-2.
The ranked list contains live (node, instance) pairs in rendezvous order at the sampled wall time. -/
structure Observation where
  authority : Nat
  beforeCut : Option Nat
  afterCut : Option Nat
  beforeRoster : Nat
  afterRoster : Nat
  live : List (Nat × Nat)
  owner : Nat × Nat

def eligible (o : Observation) : Bool :=
  decide (o.beforeCut = some o.authority ∧ o.afterCut = some o.authority ∧
    o.beforeRoster = o.afterRoster ∧ o.live.head? = some o.owner)

/-- The successful write orders an observed eligibility sample.
Only the clock generation is a CAS precondition at delivery. -/
def deliver (current : Gate) (seen : Nat) (o : Observation) (a : Answer) (n : Int) :=
  propose current seen (eligible o) a n

theorem ordered_sample (g approved : Gate) (seen : Nat) (o : Observation) (a : Answer) (n : Int)
    (accepted : deliver g seen o a n = some approved) :
    g.version = seen ∧ g.pending = none ∧
    (o.beforeCut = some o.authority ∧ o.afterCut = some o.authority ∧
      o.beforeRoster = o.afterRoster ∧ o.live.head? = some o.owner) ∧
    covers a.policy g.required = true ∧ approved.pending = some n := by
  unfold deliver propose at accepted
  split at accepted
  · rename_i h
    cases accepted
    exact ⟨h.1, h.2.1, of_decide_eq_true h.2.2.1, h.2.2.2, rfl⟩
  · contradiction

/-- Projection and clear are separate store operations.
A helper uses its own snapshot even after another leader has installed a successor. -/
def replayProjection (current snapshot : Gate) : Gate :=
  { current with durable := (project { snapshot with durable := current.durable }).durable }

def clearGeneration (current snapshot : Gate) : Gate :=
  if current.version = snapshot.version then
    { current with version := current.version + 1, pending := none }
  else current

theorem delayed_helper (current snapshot : Gate) (later : snapshot.version < current.version) :
    (clearGeneration (replayProjection current snapshot) snapshot).pending = current.pending ∧
    (clearGeneration (replayProjection current snapshot) snapshot).version = current.version := by
  simp [clearGeneration, replayProjection, Nat.ne_of_gt later]

def drain (g : Gate) (horizon : Option Int) : Prop :=
  ∃ n, g.durable = some n ∧ elapsed horizon n

theorem blocked_projection (g : Gate) (n : Int) (a : Answer) (o : Observation)
    (pending : g.pending = some n) (prior : Int) (durable : g.durable = some prior) :
    deliver g g.version o a a.loUs = none ∧ drain g (some prior) ∧ ¬drain g none := by
  simp [deliver, propose, pending, drain, durable, elapsed]

/-- One pool projection, with its first contact before departure.
The repeated payload is a storage-level ABA challenge even if the caller normally suppresses equal writes. -/
def crashHistory : Bool :=
  let narrow : Bounds := ⟨1, 2, 1⟩
  let wide : Bounds := ⟨120000000, 120000000, 500⟩
  let start : Gate := ⟨0, narrow, none, none⟩
  let joined := acquire start wide
  let old : Observation := ⟨7, some 7, some 7, 3, 3, [(1, 4)], (1, 4)⟩
  let changed := { old with afterRoster := 4 }
  let next := { old with beforeRoster := 4, afterRoster := 4, live := [(2, 5)], owner := (2, 5) }
  let answer : Answer := ⟨wide, wide, 120010000⟩
  let n := cutoff joined answer 0 0
  match deliver joined start.version old answer n,
      deliver joined joined.version old { answer with policy := narrow } n,
      deliver joined joined.version changed answer n,
      deliver joined joined.version old answer n with
  | none, none, none, some first =>
    let crashed := project first
    let ready := clearGeneration (replayProjection crashed first) first
    match deliver ready ready.version next answer n with
    | some second =>
      let resumed := clearGeneration (replayProjection second first) first
      decide (resumed.pending = some 10 ∧ resumed.durable = some 10 ∧ resumed.version = 4)
    | none => false
  | _, _, _, _ => false

theorem crash_history : crashHistory = true := by decide

/-- A reservation does not consume any target.
Completion (including a pin) must compare the exact returned generation. -/
structure Navigation where
  generation : Nat
  target : Nat
  afterName : Nat
  deriving DecidableEq

def reserve (current seen : Navigation) (fourth : Nat) : Option Navigation :=
  if current.generation = seen.generation then
    some ⟨seen.generation + 1, seen.target, fourth⟩
  else none

theorem interrupted_window (s : Navigation) (fourth : Nat) :
    ∃ r, reserve s s fourth = some r ∧ r.target = s.target ∧ r.afterName = fourth ∧
      reserve r s fourth = none := by
  refine ⟨⟨s.generation + 1, s.target, fourth⟩, ?_⟩
  simp [reserve]

end RTDB.Cell.ReceiptRace.Clock

namespace RTDB.Cell.ReceiptRace.Clock

/-- Completed windows since the last interruption with no advancing covering hit on the chosen target.
Distance counts names ahead of a stable source covering and advancing every batch.
A hit on another batch pins a predecessor at most three steps closer.
A miss with fewer than four predecessors would have reached the stable source. -/
inductive Waiting : Nat → Nat → Nat → Prop where
  | start (d : Nat) : Waiting d d 0
  | miss {initial d visits : Nat} (prior : Waiting initial d visits)
      (outside : 4 ≤ d) (selected : Bool) :
      Waiting initial (d - 4) (visits + if selected then 1 else 0)
  | otherHit {initial d visits : Nat} (prior : Waiting initial d visits)
      (index : Nat) (within : index < 4) (beforeOrAt : index ≤ d) :
      Waiting initial (d - index) visits

theorem missed_visits {initial d visits : Nat} (trace : Waiting initial d visits) :
    4 * visits + d ≤ initial := by
  induction trace with
  | start => omega
  | miss prior outside selected ih => cases selected <;> simp <;> omega
  | otherHit => omega

theorem recurrent_batch {initial d visits : Nat} (trace : Waiting initial d visits) :
    visits < windows initial := by
  have bound := missed_visits trace
  unfold windows
  omega

end RTDB.Cell.ReceiptRace.Clock

namespace RTDB.Cell.ReceiptRace.Clock

/-- Sorted data names rank above zero, excluding Control.
The boundary is exclusive even when the previous pool has departed. -/
def probeNames (names : List Nat) (afterName : Nat) : List Nat :=
  ((names.filter (fun n => decide (afterName < n))) ++
    names.filter (fun n => decide (n ≤ afterName))).take 5

def beforeDispatch (current seen : Navigation) (names : List Nat) : Option Navigation :=
  match probeNames names seen.afterName with
  | _ :: _ :: _ :: fourth :: _ :: _ => reserve current seen fourth
  | _ => some seen

theorem fifth_reserves (s : Navigation) (names : List Nat) (a b c d e : Nat)
    (selected : probeNames names s.afterName = [a,b,c,d,e]) :
    ∃ r, beforeDispatch s s names = some r ∧ r.target = s.target ∧
      r.afterName = d ∧ beforeDispatch r s names = none := by
  simpa [beforeDispatch, selected] using interrupted_window s d

/-- The lower bound and policy come from one birth-floor read. A stalled
answer remains available for a lagging scope, but cannot end the search. -/
def useful (required : Bounds) (sample : Option Int) (a : Answer) : Bool :=
  covers a.policy required && match sample with
    | none => true
    | some floor => decide (floor < a.loUs)

theorem useful_iff (required : Bounds) (sample : Option Int) (a : Answer) :
    useful required sample a = true ↔ covers a.policy required = true ∧
      ∀ n, sample = some n → n < a.loUs := by
  cases sample <;> simp [useful]

def firstUseful (window : List Nat) (returned : Nat) (reply : Nat → Option Answer)
    (required : Bounds) (sample : Option Int) : Option Nat :=
  (window.take (min returned 4)).find? fun name =>
    match reply name with
    | none => false
    | some a => useful required sample a

theorem probe_cap (names : List Nat) (returned : Nat) (reply : Nat → Option Answer)
    (required : Bounds) (sample : Option Int) :
    firstUseful (names.take 5) returned reply required sample =
      firstUseful names returned reply required sample ∧
      ((names.take 5).take (min returned 4)).length * 2 ≤ 8 := by
  have cap : min (min returned 4) 5 = min returned 4 := by omega
  have reverseCap : min 5 (min returned 4) = min returned 4 := by omega
  simp [firstUseful, List.take_take, cap, reverseCap] <;> omega

theorem reached_prefix (prior rest : List Nat) (source count : Nat)
    (within : prior.length < count) :
    source ∈ (prior ++ source :: rest).take count := by
  induction prior generalizing count with
  | nil => cases count with
    | zero => simp at within
    | succ => simp
  | cons x xs ih =>
    cases count with
    | zero => omega
    | succ n =>
      have shorter : xs.length < n := by simp at within <;> omega
      simp [ih n shorter]

theorem covered_prefix (prior rest : List Nat) (source returned : Nat)
    (reply : Nat → Option Answer) (required : Bounds) (sample : Option Int) (a : Answer)
    (reached : prior.length < min returned 4)
    (answer : reply source = some a) (advancing : useful required sample a = true) :
    ∃ hit b, firstUseful (prior ++ source :: rest) returned reply required sample = some hit ∧
      reply hit = some b ∧ useful required sample b = true := by
  unfold firstUseful
  cases found : ((prior ++ source :: rest).take (min returned 4)).find? (fun name =>
      match reply name with
      | none => false
      | some b => useful required sample b) with
  | none =>
    have missed := List.find?_eq_none.mp found source (reached_prefix prior rest source _ reached)
    simp [answer, advancing] at missed
  | some hit =>
    have valid := List.find?_some found
    cases got : reply hit with
    | none => simp [got] at valid
    | some b => exact ⟨hit, b, rfl, got, by simpa [got] using valid⟩

/-- Feed the distance argument with an actual completed failed window.
The next distance drops exactly four on stable circular order. -/
theorem completed_miss (prior rest : List Nat) (source : Nat)
    (reply : Nat → Option Answer) (required : Bounds) (sample : Option Int) (a : Answer)
    (answer : reply source = some a) (advancing : useful required sample a = true)
    (miss : firstUseful (prior ++ source :: rest) 4 reply required sample = none)
    (initial visits : Nat) (history : Waiting initial prior.length visits) :
    Waiting initial (prior.drop 4).length (visits + 1) ∧ visits + 1 < windows initial := by
  have far : 4 ≤ prior.length := by
    apply Nat.le_of_not_gt
    intro close
    obtain ⟨_, _, hit, _⟩ := covered_prefix prior rest source 4 reply required sample a
      (by omega) answer advancing
    rw [miss] at hit
    contradiction
  have more : Waiting initial (prior.length - 4) (visits + 1) := .miss history far true
  exact ⟨by simpa using more, recurrent_batch more⟩

structure ProbeTurn where
  seen : Navigation
  names : List Nat
  targets : List Nat
  returned : Nat
  reply : Nat → Option Answer
  required : Bounds
  sample : Option Int

def picked (t : ProbeTurn) := firstUseful (probeNames t.names t.seen.afterName) t.returned t.reply t.required t.sample

/-- A recurrent overlap of target selection and useful service is enough
even with churn. Earlier hits can serve that same target. -/
theorem changing_membership (turn : Nat → ProbeTurn) (target : Nat)
    (overlap : ∀ start, ∃ i ≥ start, ∃ (prior rest : List Nat) (source : Nat) (a : Answer),
      target ∈ (turn i).targets.take 8 ∧
      probeNames (turn i).names (turn i).seen.afterName = prior ++ source :: rest ∧
      prior.length < min (turn i).returned 4 ∧
      (turn i).reply source = some a ∧ useful (turn i).required (turn i).sample a = true) :
    ∀ start, ∃ i ≥ start, ∃ hit b, target ∈ (turn i).targets.take 8 ∧
      picked (turn i) = some hit ∧ (turn i).reply hit = some b ∧
      useful (turn i).required (turn i).sample b = true := by
  intro start
  obtain ⟨i, later, prior, rest, source, a, selected, order, close, answer, valid⟩ := overlap start
  obtain ⟨hit, b, found, got, ok⟩ := covered_prefix prior rest source _ _ _ _ a close answer valid
  exact ⟨i, later, hit, b, selected, by rw [picked, order]; exact found, got, ok⟩

theorem productive_birth (g : Gate) (o : Observation) (a : Answer)
    (ready : g.pending = none) (rank : eligible o = true)
    (covered : covers a.policy g.required = true) (newer : ∀ n, g.durable = some n → n < a.loUs) :
    ∃ approved, deliver g g.version o a a.loUs = some approved ∧
      (project approved).durable = some a.loUs := by
  refine ⟨{ g with version := g.version + 1, pending := some a.loUs }, ?_, ?_⟩
  · simp [deliver, propose, ready, rank, covered]
  · cases prior : g.durable with
    | none => simp [project, prior]
    | some n =>
      have lt := newer n prior
      simp [project, prior] <;> omega

/-- A completed prefix may select an earlier answer than the assumed
source. Use that actual reply. The joined policy must dominate the policy at
decision, the sampled floor must still apply and the write must reach the
ready generation. Readiness alone supplies no dispatch or clock progress. -/
theorem picked_projection (t : ProbeTurn) (hit : Nat) (g : Gate) (o : Observation)
    (found : picked t = some hit) (same : t.sample = g.durable)
    (joined : covers t.required g.required = true)
    (ready : g.pending = none) (rank : eligible o = true) :
    ∃ b approved, t.reply hit = some b ∧ (∀ n, g.durable = some n → n < b.loUs) ∧
      deliver g g.version o b b.loUs = some approved ∧
      (project approved).durable = some b.loUs := by
  unfold picked firstUseful at found
  have valid := List.find?_some found
  cases got : t.reply hit with
  | none => simp [got] at valid
  | some b =>
    have good : useful t.required g.durable b = true := by simpa [got, same] using valid
    obtain ⟨policy, newer⟩ := (useful_iff _ _ _).mp good
    have sufficient : covers b.policy g.required = true := by
      simp only [covers, decide_eq_true_eq] at policy joined ⊢
      omega
    obtain ⟨accepted, sent, projected⟩ := productive_birth g o b ready rank sufficient newer
    exact ⟨b, accepted, by simp [got], newer, sent, projected⟩

/-- Lose the first turn before any dispatch. D leaves and F joins. The
saved exclusive boundary still exposes E and the next reservation fences
the old continuation. The live sample used for ranking is independent. -/
theorem restarted_fifth (generation target : Nat) (g : Gate) (o : Observation)
    (reply : Nat → Option Answer) (a : Answer)
    (fifth : reply 5 = some a) (covered : covers a.policy g.required = true)
    (ready : g.pending = none) (rank : eligible o = true)
    (newer : ∀ n, g.durable = some n → n < a.loUs) :
    let names := [1,2,3,4,5]
    let changed := [1,2,3,5,6]
    let start : Navigation := ⟨generation, target, 0⟩
    ∃ r s approved, beforeDispatch start start names = some r ∧
      beforeDispatch r r changed = some s ∧ s.target = target ∧
      beforeDispatch s r changed = none ∧
      firstUseful (probeNames names start.afterName) 0 reply g.required g.durable = none ∧
      firstUseful (probeNames changed r.afterName) 1 reply g.required g.durable = some 5 ∧
      deliver g g.version o a a.loUs = some approved ∧
      (project approved).durable = some a.loUs := by
  intro names changed start
  obtain ⟨r, first, saved, cursor, _⟩ := fifth_reserves start names 1 2 3 4 5 rfl
  have window : probeNames changed r.afterName = [5,6,1,2,3] := by rw [cursor] <;> rfl
  obtain ⟨s, second, kept, _, stale⟩ := fifth_reserves r changed 5 6 1 2 3 window
  obtain ⟨approved, accepted, published⟩ := productive_birth g o a ready rank covered newer
  refine ⟨r, s, approved, first, second, kept.trans saved, stale, rfl, ?_, accepted, published⟩
  rw [window]
  have one : [5,6,1,2,3].take (min 1 4) = [5] := rfl
  have good := (useful_iff g.required g.durable a).mpr ⟨covered, newer⟩
  simp only [firstUseful, one]
  simp [List.find?, fifth, good]

theorem stalled_cover_rotates :
    let bounds : Bounds := ⟨1,1,1⟩
    let reply := fun (n : Nat) => some (Answer.mk bounds bounds (if n = 5 then 200 else 100))
    let start : Navigation := ⟨0,7,0⟩
    let names := [1,2,3,4,5]
    firstUseful (probeNames names 0) 4 reply bounds none = some 1 ∧
    firstUseful (probeNames names 0) 4 reply bounds (some 100) = none ∧
    beforeDispatch start start names = some ⟨1,7,4⟩ ∧
    firstUseful (probeNames [1,2,3,5,6] 4) 1 reply bounds (some 100) = some 5 := by
  decide

theorem stalled_help (g : Gate) (n later : Int) (a : Answer) (o : Observation)
    (blocked : g.pending = some n) (prior : Int) (old : g.durable = some prior)
    (between : prior < later) (approved : later ≤ n) :
    drain g (some prior) ∧ ¬drain g (some later) ∧
      deliver g g.version o a a.loUs = none ∧ drain (project g) (some later) := by
  have kept := blocked_projection g n a o blocked prior old
  refine ⟨kept.2.1, ?_, kept.1, ?_⟩
  · simp [drain, old, elapsed, Int.not_le.mpr between]
  · simp [drain, project, blocked, old, elapsed] <;> omega

/-- All five reservations land. Complete the unhelpful window and cancel
each useful dispatch before the fifth source can return. Repeat from 5. -/
def interruptedCycle (afterName : Nat) : Option Nat := do
  let names := [1,2,3,4,5]
  let s : Navigation := ⟨0, 7, afterName⟩
  let r ← beforeDispatch s s names
  let window := probeNames names afterName
  let bounds : Bounds := ⟨1,1,1⟩
  let reply := fun n => if n = 5 then some (Answer.mk bounds bounds 100) else none
  let returned := (window.takeWhile (fun n => decide (n ≠ 5))).length
  if (firstUseful window returned reply bounds none).isSome then none else some r.afterName

def failedRounds : Nat → Option Nat
  | 0 => some 5
  | n + 1 => do
    let a ← failedRounds n
    let b ← interruptedCycle a
    let c ← interruptedCycle b
    let d ← interruptedCycle c
    let e ← interruptedCycle d
    interruptedCycle e

theorem recurring_reservations_miss (n : Nat) : failedRounds n = some 5 := by
  induction n with
  | zero => rfl
  | succ n ih => rw [failedRounds, ih] <;> decide

end RTDB.Cell.ReceiptRace.Clock

namespace RTDB.Cell.ReceiptRace.Clock.Quiet

/-- Each file contributes its surviving minimum, or none for perpetual-only.
The catalog and floor are read from the same named root. -/
structure Work where
  reached : Bool
  next : Option Int
  deriving DecidableEq

def empty : Work := ⟨false, none⟩

def observe (floor : Option Int) (w : Work) : Option Int → Work
  | none => w
  | some h =>
    if floor.any (fun lo => decide (h ≤ lo)) then { w with reached := true }
    else { w with next := some (min (w.next.getD h) h) }

def scan (floor : Option Int) (files : List (Option Int)) : Work :=
  files.foldl (observe floor) empty

theorem empty_scan (floor : Option Int) (files : List (Option Int)) (w : Work) :
    files.foldl (observe floor) w = empty ↔ w = empty ∧ ∀ h, some h ∉ files := by
  induction files generalizing w with
  | nil => simp
  | cons file files ih =>
    rw [List.foldl_cons, ih]
    cases file with
    | none => simp [observe]
    | some h =>
      have present : ¬ (∀ k, some k ∉ some h :: files) := by
        intro absent
        exact absent h (by simp)
      constructor
      · rintro ⟨cleared, _⟩
        simp only [observe] at cleared
        split at cleared <;> simp [empty] at cleared
      · intro clear
        exact (present clear.2).elim

theorem mixed_files (floor old next : Int) (due : old ≤ floor) (future : floor < next) :
    scan (some floor) [some old, none, some next] = ⟨true, some next⟩ ∧
    scan (some floor) [some next, some old] = ⟨true, some next⟩ := by
  simp [scan, observe, Option.any, empty, due, Int.not_le.mpr future] <;> omega

inductive Witness
  | notDue | retrySoon | advanced
  deriving DecidableEq

inductive Progress
  | done | soon | later (horizon : Int)
  deriving DecidableEq

/-- None denotes a named root that could not be opened.
The writer without a published Home root contributes an empty file list. -/
def progress (work : Option Work) (owed : Bool) (answer : Witness) : Progress :=
  match work with
  | none => .soon
  | some w =>
    if owed || w.reached then .soon
    else match w.next with
      | none => .done
      | some h => if answer = .notDue then .later h else .soon

theorem done_iff (work : Option Work) (owed : Bool) (answer : Witness) :
    progress work owed answer = .done ↔ work = some empty ∧ owed = false := by
  cases work with
  | none => simp [progress]
  | some w =>
    obtain ⟨reached, next⟩ := w
    cases reached <;> cases next <;> cases owed <;> cases answer <;> simp [progress, empty]

theorem bounded_stays_due (floor : Option Int) (files : List (Option Int)) (h : Int)
    (present : some h ∈ files) (owed : Bool) (answer : Witness) :
    progress (some (scan floor files)) owed answer ≠ .done := by
  intro done
  have clear := Option.some.inj ((done_iff _ _ _).mp done).1
  exact ((empty_scan floor files empty).mp clear).2 h present

/-- The indexed generation, including each renewal, is the conditional
settlement identity. Before settlement the claimed successor stays queued. -/
structure Claim where
  generation : Nat
  rearmed : Bool
  due : Int
  deriving DecidableEq

def finish (current : Claim) (held : Nat) (now delay : Int) (result : Progress) : Option Claim :=
  if current.generation ≠ held then some current
  else if current.rearmed then some ⟨held + 1, false, now⟩
  else match result with
    | .done => none
    | .soon => some ⟨held + 1, false, now + delay⟩
    | .later h => some ⟨held + 1, false, max ((max h 0 + 999) / 1000) (now + delay)⟩

theorem retirement_requires_empty (current : Claim) (held : Nat) (now delay : Int)
    (floor : Option Int) (files : List (Option Int)) (owed : Bool) (answer : Witness)
    (retired : finish current held now delay (progress (some (scan floor files)) owed answer) = none) :
    current.generation = held ∧ current.rearmed = false ∧ owed = false ∧
      ∀ h, some h ∉ files := by
  unfold finish at retired
  split at retired
  · contradiction
  · rename_i same
    split at retired
    · contradiction
    · rename_i quiet
      cases result : progress (some (scan floor files)) owed answer with
      | soon | later => simp [result] at retired
      | done =>
        have closed := (done_iff _ _ _).mp result
        exact ⟨by omega, by simpa using quiet, closed.2,
          ((empty_scan floor files empty).mp (Option.some.inj closed.1)).2⟩

/-- Project to the eligible, untaken quiet files of a plan.
If all four offered rewrites land and remove those minima, re-planning
a fixed finite backlog without new files strictly decreases this count. -/
theorem rewrite_progress (eligible : List Nat) (nonempty : eligible ≠ []) :
    (eligible.take 4).length ≤ 4 ∧ (eligible.drop 4).length < eligible.length := by
  cases eligible with
  | nil => contradiction
  | cons => simp only [List.length_take, List.length_drop, List.length_cons] <;> omega

/-- A lost job, a competing plan or a missed wake need not reduce
the backlog. Count only installed removals of the offered prefix.
A rewritten file with another minimum is new work outside this bound. -/
def passes : List Bool → List Nat → List Nat
  | [], files => files
  | installed :: rest, files =>
    passes rest (if installed then files.drop 4 else files)

theorem successful_passes (turns : List Bool) (eligible : List Nat) :
    (passes turns eligible).length = eligible.length - 4 * (turns.filter id).length := by
  induction turns generalizing eligible with
  | nil => simp [passes]
  | cons installed rest ih =>
    cases installed <;> simp [passes, ih] <;> omega

theorem finite_backlog (turns : List Bool) (eligible : List Nat)
    (enough : eligible.length ≤ 4 * (turns.filter id).length) :
    passes turns eligible = [] := by
  have length := successful_passes turns eligible
  cases result : passes turns eligible with
  | nil => rfl
  | cons =>
    rw [result, List.length_cons] at length
    omega

end RTDB.Cell.ReceiptRace.Clock.Quiet
