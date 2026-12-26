import Std

namespace RTDB.Writer.EraseAdmission

/-- A bounded leg needs evidence of a grant strictly before expiry. -/
def legLive (expiry grant : Option Int) : Prop :=
  ∀ limit, expiry = some limit → ∃ tick, grant = some tick ∧ tick < limit

theorem bounded_leg_needs_grant (limit : Int) :
    ¬ legLive (some limit) none := by
  simp [legLive]

theorem expired_leg_refused {limit tick : Int} (late : limit ≤ tick) :
    ¬ legLive (some limit) (some tick) := by
  simp [legLive] <;> omega

/-- A delayed commit cannot restart the legal erase clock. -/
def origin (request : Option Int) (commit : Int) : Int :=
  min (request.getD commit) commit

theorem deadline_bounded (request : Option Int) (commit duration : Int) :
    origin request commit + duration ≤ commit + duration ∧
    ∀ start, request = some start → origin request commit + duration ≤ start + duration := by
  cases request <;> simp [origin] <;> omega

/-- The decision and its stamp share the same bounded origin. -/
def witnessed (decision ceiling assigned witness : Int) : Prop :=
  assigned = decision ∧ decision = ceiling ∧ ceiling = witness

theorem cutoff_exact {decision ceiling assigned witness : Int}
    (valid : witnessed decision ceiling assigned witness) (duration : Int) :
    assigned + duration = ceiling + duration ∧ assigned + duration = witness + duration := by
  unfold witnessed at valid
  omega

/-- A resolution owes the earliest of its legal, family and first-part deadlines, immediately when late. -/
def resolutionDeadline (commit legal : Int) (family first : Option Int) : Int :=
  max commit (min legal (min (family.getD legal) (first.getD legal)))

theorem resolution_cannot_restart_the_clock {decision ceiling assigned witness duration : Int}
    (valid : witnessed decision ceiling assigned witness) (positive : 0 ≤ duration)
    (family first : Option Int) :
    let due := resolutionDeadline assigned (assigned + duration) family first
    assigned ≤ due ∧ due ≤ witness + duration ∧
      (∀ inherited, family = some inherited ∨ first = some inherited → due ≤ inherited ∨ due = assigned) := by
  have same := (cutoff_exact valid duration).2
  cases family <;> cases first <;> simp [resolutionDeadline, Int.min_def, Int.max_def] <;> grind

def retainCopy {E : Type} : Except E Bool → Except E Bool
  | .error reason => .error reason
  | .ok erased => .ok (!erased)

/-- Reads stop at the first erased attachment or the first missing answer. -/
def checkHolds {E : Type} : List (Except E Bool) → Except E Bool
  | [] => .ok true
  | answer :: rest =>
    match retainCopy answer with
    | .error reason => .error reason
    | .ok false => .ok false
    | .ok true => checkHolds rest

theorem a_kept_copy_has_all_its_answers {E : Type} (answers : List (Except E Bool)) :
    checkHolds answers = .ok true ↔ ∀ a ∈ answers, a = .ok false := by
  induction answers with
  | nil => simp [checkHolds]
  | cons answer rest ih =>
    cases answer with
    | error => simp [checkHolds, retainCopy]
    | ok erased => cases erased <;> simp [checkHolds, retainCopy, ih]

def uniqueStep {T : Type} (first : Option T) (another : Bool) : Option T :=
  if another then none else first

def counted (puts copies : Nat) : Prop := puts = copies

def sameOrder (canonical slot fingerprint : Bool) : Prop :=
  canonical = true ∧ slot = true ∧ fingerprint = true

/-- A follower accepts the one preparation that the writer named, with its exact number of puts. -/
theorem one_preparation_for_the_order {T : Type} {first : Option T} {step : T}
    {another canonical slot fingerprint : Bool} {puts copies : Nat}
    (selected : uniqueStep first another = some step)
    (accepted : sameOrder canonical slot fingerprint) (size : counted puts copies) :
    first = some step ∧ another = false ∧ canonical = true ∧ slot = true ∧
      fingerprint = true ∧ copies = puts := by
  cases another with
  | true => simp [uniqueStep] at selected
  | false => exact ⟨selected, rfl, accepted.1, accepted.2.1, accepted.2.2, Eq.symm size⟩

#print axioms a_kept_copy_has_all_its_answers
#print axioms one_preparation_for_the_order

def localMember (member database : List UInt8) : Prop := member = database

def inNamespace (namespaceId : Option (List UInt8)) (expected : List UInt8) : Prop :=
  namespaceId = some expected

def replayReceipt {T : Type} (same : Bool) (receipt : T) : Option T :=
  if same then some receipt else none

/-- Recognition of a recorded order and replay of its retained row check independent coordinates. -/
theorem retry_keeps_the_member_and_receipt {T : Type} {member database expected : List UInt8}
    {namespaceId : Option (List UInt8)} {same : Bool} {stored returned : T}
    (own : localMember member database) (named : inNamespace namespaceId expected)
    (replayed : replayReceipt same stored = some returned) :
    member = database ∧ namespaceId = some expected ∧ same = true ∧ returned = stored := by
  refine ⟨own, named, ?_⟩
  cases same with
  | false => simp [replayReceipt] at replayed
  | true =>
    have exactReceipt : stored = returned := by simpa [replayReceipt] using replayed
    exact ⟨rfl, exactReceipt.symm⟩

def uniqueResolution (duplicate ordered : Bool) : Prop := duplicate = false ∧ ordered = true

def resolutionReceipt (canonical slot fingerprint applied adapter : Bool) (start commit : Int) : Prop :=
  sameOrder canonical slot fingerprint ∧ applied = true ∧ adapter = false ∧ start ≤ commit

def resolutionMetadata (edits floors : Bool) (settlement : Option Bool) : Prop :=
  edits = false ∧ floors = false ∧ ∀ release, settlement = some release → release = true

def takesModels (part : Nat) : Prop := part = 0

/-- Only the first part takes the models, and any staging edit must release erased stock. -/
theorem resolution_confines_the_staging_edit
    {duplicate ordered canonical slot fingerprint applied adapter edits floors : Bool}
    {start commit : Int} {settlement : Option Bool} {part : Nat}
    (one : uniqueResolution duplicate ordered)
    (receipt : resolutionReceipt canonical slot fingerprint applied adapter start commit)
    (metadata : resolutionMetadata edits floors settlement) (later : 0 < part) :
    duplicate = false ∧ ordered = true ∧ sameOrder canonical slot fingerprint ∧
      applied = true ∧ adapter = false ∧ start ≤ commit ∧ edits = false ∧ floors = false ∧
      (settlement = none ∨ settlement = some true) ∧ ¬ takesModels part := by
  refine ⟨one.1, one.2, receipt.1, receipt.2.1, receipt.2.2.1, receipt.2.2.2,
    metadata.1, metadata.2.1, ?_, Nat.ne_of_gt later⟩
  cases h : settlement with
  | none => exact Or.inl rfl
  | some release => exact Or.inr (congrArg some (metadata.2.2 release h))

#print axioms retry_keeps_the_member_and_receipt
#print axioms resolution_confines_the_staging_edit

end RTDB.Writer.EraseAdmission
