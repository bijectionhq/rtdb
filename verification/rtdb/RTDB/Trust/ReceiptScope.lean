/- The Control observation for one authenticated principal and full issued retry key. -/
namespace RTDB.Trust.ReceiptScope

abbrev Actor := Nat
abbrev Birth := Nat
abbrev Namespace := Nat

inductive Entry (α : Type) where
  | absent
  | present (value : α)
  | unreadable
  deriving DecidableEq, Repr

structure OriginalSlot where
  birth : Birth
  grantNamespace : Namespace
  deriving DecidableEq, Repr

inductive Disposition where
  | pending
  | recorded
  | terminal
  deriving DecidableEq, Repr

inductive Decision where
  | order (slot : OriginalSlot)
  | resolve (slot : OriginalSlot) (disposition : Disposition)
  | rebound
  | indeterminate
  deriving DecidableEq, Repr

structure Binding where
  birth : Birth
  horizon : Option Int
  deriving DecidableEq, Repr

structure RetirementEvidence where
  birth : Birth
  witnessedLower : Int
  receiptRetired : Bool

abbrev ControlIndex := Actor → Entry Binding
abbrev BirthHistory := Birth → Entry OriginalSlot
abbrev Receipts := OriginalSlot → Entry Disposition

def installBirth (index : ControlIndex) (actor : Actor) (binding : Binding) : ControlIndex :=
  fun each =>
    if each = actor then
      match index actor with
      | .absent => .present binding
      | current => current
    else index each

def retireBirth (index : ControlIndex) (actor : Actor) (evidence : RetirementEvidence) : ControlIndex :=
  fun each =>
    if each = actor then
      match index actor with
      | .present ⟨birth, some cutoff⟩ =>
        if evidence.birth = birth ∧ evidence.receiptRetired = true ∧ cutoff < evidence.witnessedLower
        then .absent else index actor
      | current => current
    else index each

def settle (index : ControlIndex) (actor : Actor) (named : Birth) (candidate : Namespace)
    (history : BirthHistory) (receipts : Receipts) (disclose : Birth → Bool) : Decision :=
  match index actor with
  | .absent | .unreadable => .indeterminate
  | .present ⟨original, _⟩ =>
    if !disclose original then .indeterminate else
    match history original with
    | .unreadable => .indeterminate
    | .absent =>
      if original ≠ named then .rebound else
      let slot : OriginalSlot := ⟨original, candidate⟩
      match receipts slot with
      | .absent => .order slot
      | .present _ | .unreadable => .indeterminate
    | .present slot =>
      if slot.birth ≠ original then .indeterminate else
      match receipts slot with
      | .present found => .resolve slot found
      | .absent | .unreadable => .indeterminate

theorem first_claim_selects_birth (index : ControlIndex) (actor : Actor) (binding : Binding)
    (empty : index actor = .absent) :
    installBirth index actor binding actor = .present binding := by
  simp [installBirth, empty]

theorem original_birth_is_immutable (index : ControlIndex) (actor : Actor) (first replacement : Binding)
    (held : index actor = .present first) :
    installBirth index actor replacement actor = .present first := by
  simp [installBirth, held]

theorem only_receipt_retirement_clears_the_binding (index : ControlIndex) (actor : Actor)
    (birth : Birth) (cutoff lower : Int) (held : index actor = .present ⟨birth, some cutoff⟩)
    (later : cutoff < lower) :
    retireBirth index actor ⟨birth, lower, false⟩ actor = index actor ∧
    retireBirth index actor ⟨birth, lower, true⟩ actor = .absent := by
  simp [retireBirth, held]; omega

theorem retirement_cannot_use_another_birth (index : ControlIndex) (actor : Actor)
    (birth other : Birth) (cutoff lower : Int) (held : index actor = .present ⟨birth, some cutoff⟩)
    (foreign : other ≠ birth) :
    retireBirth index actor ⟨other, lower, true⟩ actor = index actor := by
  simp [retireBirth, held, foreign]

theorem retirement_requires_strictly_later_ordered_time (index : ControlIndex) (actor : Actor)
    (birth : Birth) (cutoff lower : Int) (held : index actor = .present ⟨birth, some cutoff⟩)
    (tooEarly : lower ≤ cutoff) :
    retireBirth index actor ⟨birth, lower, true⟩ actor = index actor := by
  have notLater : ¬ cutoff < lower := Int.not_lt.mpr tooEarly
  simp [retireBirth, held, notLater]

theorem an_unbounded_key_never_retires_by_time (index : ControlIndex) (actor : Actor)
    (birth : Birth) (held : index actor = .present ⟨birth, none⟩) (evidence : RetirementEvidence) :
    retireBirth index actor evidence actor = index actor := by
  simp [retireBirth, held]

theorem another_actor_cannot_change_lookup (index : ControlIndex) (actor other : Actor)
    (different : actor ≠ other) (binding : Binding) (named : Birth) (candidate : Namespace)
    (history : BirthHistory) (receipts : Receipts) (disclose : Birth → Bool) :
    settle (installBirth index other binding) actor named candidate history receipts disclose =
    settle index actor named candidate history receipts disclose := by
  simp [settle, installBirth, different]

theorem first_claim_precedes_order (index : ControlIndex) (actor : Actor)
    (named : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool) (empty : index actor = .absent) :
    settle index actor named candidate history receipts disclose = .indeterminate := by
  simp [settle, empty]

theorem lost_reply_stays_at_the_original_slot (index : ControlIndex) (actor : Actor)
    (named : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool) (slot : OriginalSlot)
    (horizon : Option Int) (bound : index actor = .present ⟨slot.birth, horizon⟩) (known : history slot.birth = .present slot)
    (found : receipts slot = .present .recorded) (allowed : disclose slot.birth = true) :
    settle index actor named candidate history receipts disclose = .resolve slot .recorded := by
  simp [settle, bound, known, found, allowed]

theorem rebind_with_proved_original_absence_releases_the_key (index : ControlIndex)
    (actor : Actor) (named original : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool)
    (horizon : Option Int) (bound : index actor = .present ⟨original, horizon⟩) (different : original ≠ named)
    (unbound : history original = .absent) (allowed : disclose original = true) :
    settle index actor named candidate history receipts disclose = .rebound := by
  simp [settle, bound, different, unbound, allowed]

theorem unreadable_original_history_preserves_indeterminacy (index : ControlIndex)
    (actor : Actor) (named original : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool)
    (horizon : Option Int) (bound : index actor = .present ⟨original, horizon⟩) (unknown : history original = .unreadable) :
    settle index actor named candidate history receipts disclose = .indeterminate := by
  simp [settle, bound, unknown]

/-- The position belongs to the original database log. Only a fresh quorum
    round can supply a confirmed position for its receipt directory. -/
inductive DirectoryCut where
  | unconfirmed
  | confirmed (position : Nat)

def settleConfirmed (index : ControlIndex) (actor : Actor) (named : Birth) (candidate : Namespace)
    (history : BirthHistory) (receipts : Receipts) (disclose : Birth → Bool)
    (firstClaim : Nat) (cut : DirectoryCut) : Decision :=
  match cut with
  | .unconfirmed => .indeterminate
  | .confirmed position =>
    if firstClaim ≤ position then settle index actor named candidate history receipts disclose
    else .indeterminate

theorem unconfirmed_or_stale_preserves_the_key (index : ControlIndex) (actor : Actor)
    (named : Birth) (candidate : Namespace) (history : BirthHistory) (receipts : Receipts)
    (disclose : Birth → Bool) (floor position : Nat) (old : position < floor) :
    settleConfirmed index actor named candidate history receipts disclose floor .unconfirmed = .indeterminate ∧
    settleConfirmed index actor named candidate history receipts disclose floor (.confirmed position) = .indeterminate := by
  simp [settleConfirmed, Nat.not_le.mpr old]

theorem confirmed_absence_releases_at_or_above_claim (index : ControlIndex)
    (actor : Actor) (named original : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool) (horizon : Option Int)
    (bound : index actor = .present ⟨original, horizon⟩) (different : original ≠ named)
    (absent : history original = .absent) (allowed : disclose original = true)
    (floor position : Nat) (covers : floor ≤ position) :
    settleConfirmed index actor named candidate history receipts disclose floor (.confirmed position) = .rebound := by
  simpa [settleConfirmed, covers] using
    rebind_with_proved_original_absence_releases_the_key index actor named original candidate history
      receipts disclose horizon bound different absent allowed

end RTDB.Trust.ReceiptScope

#print axioms RTDB.Trust.ReceiptScope.unconfirmed_or_stale_preserves_the_key
#print axioms RTDB.Trust.ReceiptScope.confirmed_absence_releases_at_or_above_claim

#print axioms RTDB.Trust.ReceiptScope.first_claim_selects_birth
#print axioms RTDB.Trust.ReceiptScope.original_birth_is_immutable
#print axioms RTDB.Trust.ReceiptScope.only_receipt_retirement_clears_the_binding
#print axioms RTDB.Trust.ReceiptScope.retirement_cannot_use_another_birth
#print axioms RTDB.Trust.ReceiptScope.retirement_requires_strictly_later_ordered_time
#print axioms RTDB.Trust.ReceiptScope.an_unbounded_key_never_retires_by_time
#print axioms RTDB.Trust.ReceiptScope.another_actor_cannot_change_lookup
#print axioms RTDB.Trust.ReceiptScope.first_claim_precedes_order
#print axioms RTDB.Trust.ReceiptScope.lost_reply_stays_at_the_original_slot
#print axioms RTDB.Trust.ReceiptScope.rebind_with_proved_original_absence_releases_the_key
#print axioms RTDB.Trust.ReceiptScope.unreadable_original_history_preserves_indeterminacy
