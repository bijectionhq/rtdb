import Std

namespace RTDB.Transaction.Submission

/-- A net change must fit the accumulator at the instant where it is applied. -/
def shiftFits (held delta lower upper : Int) : Prop :=
  lower - held ≤ delta ∧ delta ≤ upper - held

theorem coincident_shift_returns {held delta lower upper : Int}
    (initial : lower ≤ held ∧ held ≤ upper) (fits : shiftFits held delta lower upper) :
    lower ≤ held + delta ∧ held + delta ≤ upper ∧ shiftFits (held + delta) (-delta) lower upper := by
  unfold shiftFits at *
  omega

def editWidth (removed : Nat) (put : Bool) : Nat := removed + (if put then 1 else 0)

theorem every_removal_precedes_the_put {index removed : Nat} (old : index < removed) :
    index < editWidth removed true - 1 ∧ editWidth removed false = removed := by
  simp [editWidth, old]

/-- The stable frame reserves space for the attempt fields and blinding on every retry. -/
def leaseCovers (attached reserved : Nat) : Prop :=
  ∀ stable : Nat, stable + attached + 99 ≤ stable + reserved + 99

def withinLimit (bytes limit : Nat) : Prop := bytes ≤ limit

theorem lease_covers (attached reserved : Nat) :
    leaseCovers attached reserved ↔ attached ≤ reserved := by
  constructor
  · intro covers
    have atZero := covers 0
    omega
  · intro fits stable
    omega

theorem retry_fits {attached reserved stable limit : Nat}
    (covered : leaseCovers attached reserved)
    (budget : withinLimit (stable + reserved + 99) limit) :
    withinLimit (stable + attached + 99) limit :=
  Nat.le_trans (covered stable) budget

def scopePosition (held : Option Nat) : Nat := held.getD 0

/-- Preparation is requested by an empty frame.
Once a cut is held, the frame must include at least one tuple. -/
def scopeFrame (width through tuples : Nat) : Prop :=
  (width = 0 ∧ through = 0 ∧ tuples = 0) ∨ (width = 32 ∧ 0 < through ∧ 0 < tuples)

theorem scoped_submission (held : Option Nat) (tuples : Nat) :
    scopeFrame (if held.isSome then 32 else 0) (scopePosition held) tuples ↔
      (match held with
       | none => tuples = 0
       | some position => 0 < position ∧ 0 < tuples) := by
  cases held <;> simp [scopeFrame, scopePosition]

def lineageFrame (named primary alternative : Bool) : Prop :=
  named = (primary || alternative)

def isolated (operations guards : Nat) (alternative timed : Bool) : Prop :=
  operations = 1 ∧ guards = 0 ∧ alternative = false ∧ timed = false

def filled (entries limit : Nat) : Prop :=
  0 < entries ∧ entries ≤ limit

/-- Every accepted sweep or reclamation page names exactly one operation and a first entry.
The cap includes this entry. -/
theorem maintenance_page {Op Entry Guard : Type} {ops : List Op} {guards : List Guard}
    {entries : List Entry} {alternative timed : Bool} {limit : Nat}
    (alone : isolated ops.length guards.length alternative timed)
    (size : filled entries.length limit) :
    (∃ op, ops = [op]) ∧ guards = [] ∧ alternative = false ∧ timed = false ∧
      ∃ first rest, entries = first :: rest ∧ rest.length < limit := by
  obtain ⟨single, empty, alt, time⟩ := alone
  refine ⟨?_, by simpa using empty, alt, time, ?_⟩
  · cases ops with
    | nil => simp at single
    | cons op tail =>
      have h : tail = [] := by simpa using single
      exact ⟨op, by rw [h]⟩
  · cases entries with
    | nil => simp [filled] at size
    | cons first rest =>
      exact ⟨first, rest, rfl, Nat.lt_of_succ_le size.2⟩

/-- A guard or cancellation can identify a row even if the mutations are all erases. -/
def cutOnly (guards : Nat) (alternative : Bool) (cancelled : Nat) (erases : Bool) : Prop :=
  guards + cancelled = 0 ∧ alternative = false ∧ erases = true

theorem no_disclosed_rows {G D : Type} (guards : List G) (cancelled : List D)
    (alternative erases : Bool) :
    cutOnly guards.length alternative cancelled.length erases ↔
      guards = [] ∧ cancelled = [] ∧ alternative = false ∧ erases = true := by
  simp [cutOnly, and_assoc]

/-- Binding can be postponed only while the primary arm can lose to an alternative. -/
def defersBindings (primary alternative conditional binds : Bool) : Prop :=
  primary = true ∧ alternative = true ∧ conditional = true ∧ binds = true

theorem a_single_arm_never_defers {ops guards cancelled : Nat}
    {primary alternative timed erases conditional binds : Bool}
    (single : isolated ops guards alternative timed ∨ cutOnly guards alternative cancelled erases) :
    ¬ defersBindings primary alternative conditional binds := by
  intro deferred
  have absent : alternative = false := single.elim (fun h => h.2.2.1) (fun h => h.2.1)
  exact Bool.false_ne_true (absent.symm.trans deferred.2.1)

/-- Ticket shape is checked before the writer decides whether the turn has lapsed. -/
def ticketFrame (database : Bool) (sequence : Nat) (lapse : Bool) : Prop :=
  database = true ∧ 0 < sequence ∧ lapse = true

theorem ticket_coordinates {Database : Type} (id : Option Database) (sequence : Nat) (atTime : Option Int) :
    ticketFrame id.isSome sequence atTime.isSome ↔
      ∃ owner prior instant, id = some owner ∧ sequence = Nat.succ prior ∧ atTime = some instant := by
  cases id <;> cases sequence <;> cases atTime <;> simp [ticketFrame]

def requiresAdmission (namespaced supplied : Bool) : Prop :=
  namespaced = true ∨ supplied = true

def hiddenDecision (unrestricted : Option Bool) (readsRows : Bool) : Prop :=
  unrestricted = some false ∧ readsRows = true

theorem plain_submission_iff (namespaced supplied : Bool) :
    ¬ requiresAdmission namespaced supplied ↔ namespaced = false ∧ supplied = false := by
  cases namespaced <;> cases supplied <;> simp [requiresAdmission]

theorem hidden_decisions_require_admission (namespaced readsRows : Bool) (unrestricted : Option Bool)
    (hidden : hiddenDecision unrestricted readsRows) :
    requiresAdmission namespaced unrestricted.isSome := by
  simp [requiresAdmission, hidden.1]

/-! ## The progress notice and the terminal Submit reply

The transport authenticates the database, reads the generation and checks
the refusal effect. These laws concern the decision and cut that the reply
may carry after those checks. A status has no recorded-cut alternative. -/

def progressFloor (basis : Option Nat) : Nat := basis.getD 0

def progressDecision (previous : Option Nat) (refusalSite : Bool) (position : Nat) (floor : Option Nat)
    (generation : Nat) (basis : Option (Bool × Nat)) : Option Nat :=
  if previous = none ∧ refusalSite = false ∧ progressFloor floor < position ∧
      (basis = none ∨ basis = some (true, generation)) then some position else none

def recordedAt (position : Nat) (cut : Option Nat) : Prop := cut = some position

def terminalCut (decided cut : Option Nat) : Prop :=
  match decided with
  | none => True
  | some position => recordedAt position cut

def canValidate (decided : Option Nat) : Prop := decided = none

def exceptionalRefusal (ended withdrawn : Bool) : Prop := ended = true ∨ withdrawn = true

def recordedRefusal (decided : Nat) (cut : Option Nat) (ended withdrawn : Bool) : Prop :=
  recordedAt decided cut ∨ exceptionalRefusal ended withdrawn

def requiresStatusEvidence (position : Option Nat) : Prop := position ≠ none

def singleReply (extra : Bool) : Prop := extra = false

inductive Terminal where
  | applied (cut : Option Nat)
  | validated
  | refused (cut : Option Nat) (ended withdrawn : Bool)

/-- Applied, ErasedLate and AnswerErased all project their applied cut.
An authenticated status refusal follows the separate rule below. -/
def acceptsTerminal (decided : Option Nat) (reply : Terminal) (extra : Bool) : Prop :=
  singleReply extra ∧
    match reply with
    | .applied cut => terminalCut decided cut
    | .validated => canValidate decided
    | .refused cut ended withdrawn =>
      match decided with
      | none => True
      | some position => recordedRefusal position cut ended withdrawn

theorem announced {previous floor : Option Nat} {refusalSite : Bool} {position generation noted : Nat}
    {basis : Option (Bool × Nat)}
    (accepted : progressDecision previous refusalSite position floor generation basis = some noted) :
    previous = none ∧ refusalSite = false ∧ progressFloor floor < noted ∧
      (basis = none ∨ basis = some (true, generation)) ∧ noted = position := by
  unfold progressDecision at accepted
  split at accepted
  · rename_i h
    cases Option.some.inj accepted
    exact ⟨h.1, h.2.1, h.2.2.1, h.2.2.2, rfl⟩
  · contradiction

theorem after_progress {previous floor : Option Nat} {refusalSite extra : Bool} {position generation noted : Nat}
    {basis : Option (Bool × Nat)} {reply : Terminal}
    (accepted : progressDecision previous refusalSite position floor generation basis = some noted)
    (terminal : acceptsTerminal (some noted) reply extra) :
    extra = false ∧ progressFloor floor < position ∧
      (match reply with
       | .applied cut => cut = some position
       | .validated => False
       | .refused cut ended withdrawn => cut = some position ∨ ended = true ∨ withdrawn = true) := by
  obtain ⟨_, _, advances, _, rfl⟩ := announced accepted
  refine ⟨terminal.1, advances, ?_⟩
  cases reply with
  | applied => exact terminal.2
  | validated => exact (Option.some_ne_none _ terminal.2).elim
  | refused => exact terminal.2

theorem status_after_progress (position : Nat) (ended withdrawn : Bool) :
    (requiresStatusEvidence (some position) → exceptionalRefusal ended withdrawn) ↔
      ended = true ∨ withdrawn = true := by
  simp [requiresStatusEvidence, exceptionalRefusal]

theorem control_announced_twice (first next generation : Nat) :
    progressDecision (some first) false next none generation none = none := by
  simp [progressDecision]

theorem control_replayed_generation :
    progressDecision none false 8 (some 7) 3 (some (false, 3)) = none := by decide

theorem control_wrong_terminal :
    ¬ acceptsTerminal (some 8) (.refused (some 7) false false) false := by
  simp [acceptsTerminal, recordedRefusal, recordedAt, exceptionalRefusal]

/-- A recorded refusal needs a local timed position, a definite effect
and the class, window and evidence of the original request. -/
def recordedCut (localDb : Bool) (atPos : Nat) (timed definite bound : Bool) : Prop :=
  localDb = true ∧ atPos > 0 ∧ timed = true ∧ definite = true ∧ bound = true

def outsideLate (upper assigned : Int) : Prop := upper ≤ assigned

/-- Only the recorded late answer to the closing send can exclude an earlier send. -/
def excludesEarlier (database owner position : Nat) (recordedTime : Option Int)
    (definite bound : Bool) (upper : Int) (progress : Option Nat) (extra : Bool) : Prop :=
  recordedCut (decide (database = owner)) position recordedTime.isSome definite bound ∧
  (∃ assigned, recordedTime = some assigned ∧ outsideLate upper assigned) ∧
  acceptsTerminal progress (.refused (some position) false false) extra

theorem excluded_has_local_final_decision {database owner position : Nat}
    {recordedTime : Option Int} {definite bound : Bool} {upper : Int} {progress : Option Nat} {extra : Bool}
    (excluded : excludesEarlier database owner position recordedTime definite bound upper progress extra) :
    database = owner ∧ 0 < position ∧ recordedTime.isSome = true ∧
    definite = true ∧ bound = true ∧
    (∃ assigned, recordedTime = some assigned ∧ upper ≤ assigned) ∧ extra = false ∧
    (progress = none ∨ progress = some position) := by
  obtain ⟨⟨same, positive, timed, effect, matched⟩, side, final, agrees⟩ := excluded
  refine ⟨of_decide_eq_true same, positive, timed, effect, matched, side, final, ?_⟩
  cases progress with
  | none => exact Or.inl rfl
  | some atPos =>
    have h : position = atPos := by
      simpa [recordedRefusal, recordedAt, exceptionalRefusal] using agrees
    exact Or.inr (congrArg some h.symm)

end RTDB.Transaction.Submission
