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

end RTDB.Writer.EraseAdmission
