import Std

set_option autoImplicit false

/-! What a caller may conclude from one request, and what it may do next.

A request was decided, was refused for good, may have applied, or did nothing this time. The combinators act on these four
cases. `rust/crates/value/src/outcome.rs` is the production type, and link area `outcome` ties its decisions to
`classify`, `turn`, `standingAfter` and `withholds`. -/

namespace RTDB.Core.Outcome

inductive Effect where
  | notApplied | mayHaveApplied
  deriving DecidableEq

inductive Retry where
  | never | later | resolveFirst | now
  deriving DecidableEq

inductive Recourse where
  | sameKey | resolve
  deriving DecidableEq

inductive Fate where
  | refused
  | unknown (recourse : Recourse)
  | transient
  deriving DecidableEq

inductive Turn where
  | stop | again | sameKey
  deriving DecidableEq

inductive Audience where
  | operator | client
  deriving DecidableEq

inductive Standing where
  | clean | inDoubt
  deriving DecidableEq

def classify (effect : Effect) (retry : Retry) (priorUnknown interrupted : Bool) : Fate :=
  match priorUnknown, interrupted, effect, retry with
  | true, _, _, _ => .unknown .resolve
  | false, true, _, _ => .unknown .sameKey
  | false, false, .mayHaveApplied, .now => .unknown .sameKey
  | false, false, .mayHaveApplied, .later => .unknown .sameKey
  | false, false, .mayHaveApplied, .never => .unknown .resolve
  | false, false, .mayHaveApplied, .resolveFirst => .unknown .resolve
  | false, false, .notApplied, .now => .transient
  | false, false, .notApplied, .later => .transient
  | false, false, .notApplied, .never => .refused
  | false, false, .notApplied, .resolveFirst => .unknown .resolve

def turn : Fate → Turn
  | .refused => .stop
  | .transient => .again
  | .unknown .sameKey => .sameKey
  | .unknown .resolve => .stop

def standingAfter (prior : Standing) : Fate → Standing
  | .refused => prior
  | .transient => prior
  | .unknown _ => .inDoubt

def withholds : Audience → Bool → Bool
  | .operator, _ => false
  | .client, hidden => hidden

/-- An effect that may have applied is read as unknown, whatever the error advises about a retry. -/
theorem may_have_applied_is_unknown (retry : Retry) (priorUnknown interrupted : Bool) :
    ∃ recourse, classify .mayHaveApplied retry priorUnknown interrupted = .unknown recourse := by
  cases retry <;> cases priorUnknown <;> cases interrupted <;> exact ⟨_, rfl⟩

/-- A refusal is read only from an error that says both that nothing applied and that a retry is useless. -/
theorem refused_iff (effect : Effect) (retry : Retry) (priorUnknown interrupted : Bool) :
    classify effect retry priorUnknown interrupted = .refused ↔
      effect = .notApplied ∧ retry = .never ∧ priorUnknown = false ∧ interrupted = false := by
  cases effect <;> cases retry <;> cases priorUnknown <;> cases interrupted <;> simp [classify]

/-- A send without a key is offered only when the answered one did nothing. -/
theorem again_iff (fate : Fate) : turn fate = .again ↔ fate = .transient := by
  cases fate with
  | refused => simp [turn]
  | transient => simp [turn]
  | unknown recourse => cases recourse <;> simp [turn]

/-- Doubt lasts through every later undecided reply. -/
theorem doubt_lasts (fates : List Fate) : fates.foldl standingAfter .inDoubt = .inDoubt := by
  induction fates with
  | nil => rfl
  | cons fate fates ih => cases fate <;> exact ih

/-- A call is clean exactly when no reply left a fate unknown. -/
theorem clean_iff (fates : List Fate) :
    fates.foldl standingAfter .clean = .clean ↔ ∀ recourse, Fate.unknown recourse ∉ fates := by
  induction fates with
  | nil => simp
  | cons fate fates ih =>
    cases fate with
    | refused => simpa [standingAfter] using ih
    | transient => simpa [standingAfter] using ih
    | unknown recourse =>
      rw [List.foldl_cons]
      show fates.foldl standingAfter .inDoubt = .clean ↔ _
      rw [doubt_lasts]
      constructor
      · intro impossible
        cases impossible
      · intro absent
        exact absurd (List.mem_cons_self ..) (absent recourse)

/-- The answer to one request. A fate and its cause always come together. -/
inductive Outcome (α ε : Type) where
  | decided (answer : α)
  | undecided (fate : Fate) (cause : ε)

namespace Outcome

variable {α β γ ε δ : Type}

def fate? : Outcome α ε → Option Fate
  | .decided _ => none
  | .undecided fate _ => some fate

def bind (outcome : Outcome α ε) (next : α → Outcome β ε) : Outcome β ε :=
  match outcome with
  | .decided answer => next answer
  | .undecided fate cause => .undecided fate cause

def mapRefusal (outcome : Outcome α ε) (map : ε → δ) : Outcome α δ :=
  match outcome with
  | .decided answer => .decided answer
  | .undecided fate cause => .undecided fate (map cause)

def retryBoundary : Outcome α ε → Except (Turn × ε) α
  | .decided answer => .ok answer
  | .undecided fate cause => .error (turn fate, cause)

def redactFor (outcome : Outcome α ε) (audience : Audience) (hidden : ε → Bool) (standIn : Fate → ε) : Outcome α ε :=
  match outcome with
  | .decided answer => .decided answer
  | .undecided fate cause => .undecided fate (if withholds audience (hidden cause) then standIn fate else cause)

theorem bind_decided (answer : α) (next : α → Outcome β ε) : (decided answer).bind next = next answer := rfl

theorem bind_is_right_unital (outcome : Outcome α ε) : outcome.bind decided = outcome := by
  cases outcome <;> rfl

theorem bind_assoc (outcome : Outcome α ε) (next : α → Outcome β ε) (last : β → Outcome γ ε) :
    (outcome.bind next).bind last = outcome.bind (fun answer => (next answer).bind last) := by
  cases outcome <;> rfl

/-- What is undecided stays so, with its fate and its cause, whatever is asked of an answer. -/
theorem bind_keeps_undecided (fate : Fate) (cause : ε) (next : α → Outcome β ε) :
    (undecided fate cause : Outcome α ε).bind next = undecided fate cause := rfl

theorem map_keeps_fate (outcome : Outcome α ε) (map : ε → δ) : (outcome.mapRefusal map).fate? = outcome.fate? := by
  cases outcome <;> rfl

theorem redact_keeps_fate (outcome : Outcome α ε) (audience : Audience) (hidden : ε → Bool) (standIn : Fate → ε) :
    (outcome.redactFor audience hidden standIn).fate? = outcome.fate? := by
  cases outcome <;> rfl

/-- A refusal ends the call. -/
theorem a_refusal_is_not_sent_again (cause : ε) :
    (undecided .refused cause : Outcome α ε).retryBoundary = .error (.stop, cause) := rfl

/-- What may have applied is sent again only under its key. -/
theorem an_unknown_fate_needs_its_key (recourse : Recourse) (cause : ε) (told : ε)
    (next : (undecided (.unknown recourse) cause : Outcome α ε).retryBoundary = .error (.again, told)) : False := by
  cases recourse <;> simp [retryBoundary, turn] at next

/-- Two private causes of one fate are told alike, so an answer to a client tells nothing of a private cause but its fate. -/
theorem private_causes_are_told_alike (fate : Fate) (left right : ε) (hidden : ε → Bool) (standIn : Fate → ε)
    (leftHidden : hidden left = true) (rightHidden : hidden right = true) :
    (undecided fate left : Outcome α ε).redactFor .client hidden standIn =
      (undecided fate right : Outcome α ε).redactFor .client hidden standIn := by
  simp [redactFor, withholds, leftHidden, rightHidden]

/-- A client reads no private cause, provided that no stand-in is one. -/
theorem a_client_reads_no_private_cause (fate : Fate) (cause : ε) (hidden : ε → Bool) (standIn : Fate → ε)
    (shown : ∀ fate, hidden (standIn fate) = false) :
    ∃ told, (undecided fate cause : Outcome α ε).redactFor .client hidden standIn = undecided fate told ∧
      hidden told = false := by
  cases secret : hidden cause with
  | true => exact ⟨standIn fate, by simp [redactFor, withholds, secret], shown fate⟩
  | false => exact ⟨cause, by simp [redactFor, withholds, secret], secret⟩

/-- An operator reads every cause. -/
theorem an_operator_reads_the_cause (outcome : Outcome α ε) (hidden : ε → Bool) (standIn : Fate → ε) :
    outcome.redactFor .operator hidden standIn = outcome := by
  cases outcome <;> simp [redactFor, withholds]

end Outcome

/-! ## Rejected readings -/

/-- Reading the retry advice without the effect tells a write that may have applied as a refusal. -/
theorem retry_advice_alone_is_not_enough :
    ∃ effect retry, retry = .never ∧ classify effect retry false false ≠ .refused :=
  ⟨.mayHaveApplied, .never, rfl, by decide⟩

/-- A stand-in built from the cause tells two private causes apart. -/
theorem a_stand_in_must_not_see_the_cause :
    ∃ (standIn : Bool → Fate → Bool), standIn true .refused ≠ standIn false .refused :=
  ⟨fun cause _ => cause, by decide⟩

#print axioms may_have_applied_is_unknown
#print axioms clean_iff
#print axioms Outcome.an_unknown_fate_needs_its_key
#print axioms Outcome.private_causes_are_told_alike
#print axioms Outcome.a_client_reads_no_private_cause

end RTDB.Core.Outcome
