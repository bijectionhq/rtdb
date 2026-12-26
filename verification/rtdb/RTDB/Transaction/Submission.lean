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

def publicationTarget (sameDatabase sameKey blinded fenced : Bool) : Prop :=
  sameDatabase = true ∧ sameKey = true ∧ blinded = false ∧ fenced = false

def lineageFrame (named primary alternative : Bool) : Prop :=
  named = (primary || alternative)

theorem publication_excludes_both_fence_arms {database key blinded named primary alternative : Bool}
    (target : publicationTarget database key blinded named)
    (lineage : lineageFrame named primary alternative) :
    primary = false ∧ alternative = false := by
  have absent := target.2.2.2
  cases primary <;> cases alternative <;> simp [lineageFrame, absent] at lineage ⊢

/-- Two accepted targets of one submission agree on both its database and retry identity. -/
theorem unique_publication_target {D K : Type} [DecidableEq D] [DecidableEq K]
    (request first second : D × K) (blinded fenced : Bool)
    (one : publicationTarget (decide (request.1 = first.1)) (decide (request.2 = first.2)) blinded fenced)
    (two : publicationTarget (decide (request.1 = second.1)) (decide (request.2 = second.2)) blinded fenced) :
    first = second ∧ blinded = false ∧ fenced = false := by
  simp [publicationTarget] at one two
  exact ⟨Prod.ext (one.1.symm.trans two.1) (one.2.1.symm.trans two.2.1), one.2.2⟩

def carriesAlternative (condition : Bool) (edits : Nat) : Prop :=
  condition = true ∨ 0 < edits

/-- The deciding condition and its edits may travel in different publication parts. -/
theorem split_alternative (left right : Bool) (before after : Nat) :
    carriesAlternative (left || right) (before + after) ↔
      carriesAlternative left before ∨ carriesAlternative right after := by
  cases left <;> cases right <;> simp [carriesAlternative] <;> omega

def noTerminal (primary second : Nat) : Prop := primary + second = 0

/-- No regrouping across parts may hide an erase from either arm. -/
theorem split_terminal (a b c d : Nat) :
    noTerminal (a + c) (b + d) ↔ noTerminal a b ∧ noTerminal c d := by
  unfold noTerminal
  omega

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

end RTDB.Transaction.Submission
